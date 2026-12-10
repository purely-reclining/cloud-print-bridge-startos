"""Local conversion/resource checks; no printer or Nextcloud connections."""
import io
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

from PIL import Image
from app import worker


class ConversionLimitsTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name)
        self.addCleanup(patch.stopall)
        patch.object(worker, "log").start()

    def run_python(self, code, **kwargs):
        return worker.run_conversion([sys.executable, "-c", code], str(self.path), **kwargs)

    def test_converter_does_not_inherit_worker_environment(self):
        with patch.dict(os.environ, {"NEXTCLOUD_BRIDGE_ADDRESS": "test-bridge", "NEXTCLOUD_HOST_HEADER": "test-host", "TEST_SECRET": "dummy"}):
            result = self.run_python("import os; assert all(k not in os.environ for k in ('NEXTCLOUD_BRIDGE_ADDRESS', 'NEXTCLOUD_HOST_HEADER', 'TEST_SECRET')); print(os.environ['HOME'])")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip().decode(), str(self.path))

    def test_address_space_limit_rejects_large_allocation(self):
        with patch.object(worker, "MAX_CONVERSION_ADDRESS_SPACE", 64 * 1024 * 1024):
            result = self.run_python("a = bytearray(128 * 1024 * 1024)")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"MemoryError", result.stderr)

    def test_existing_lower_soft_limit_is_not_raised(self):
        import resource
        limit = resource.getrlimit(resource.RLIMIT_FSIZE)
        self.assertTrue(limit[1] == resource.RLIM_INFINITY or limit[1] >= 1024)
        cmd = worker.conversion_limited_command([sys.executable, "-c", "import resource; assert resource.getrlimit(resource.RLIMIT_FSIZE) == (1024, 1024)"], 4096)
        result = subprocess.run([sys.executable, "-c", "import os, resource, sys; _, hard=resource.getrlimit(resource.RLIMIT_FSIZE); resource.setrlimit(resource.RLIMIT_FSIZE,(1024,hard)); os.execv(sys.argv[1],sys.argv[1:])", *cmd], capture_output=True, timeout=5)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_file_size_limit_is_enforced_during_conversion(self):
        result = self.run_python("open('oversized','wb').write(b'x'*16384)", file_limit=4096)
        self.assertNotEqual(result.returncode, 0)
        self.assertLessEqual((self.path / "oversized").stat().st_size, 4096)

    def test_diagnostics_limit_on_both_streams(self):
        for stream in ("stdout", "stderr"):
            with self.subTest(stream=stream), patch.object(worker, "MAX_CONVERSION_LOG_BYTES", 4096):
                with self.assertRaises(worker.ConversionLimitError):
                    self.run_python(f"import sys; sys.{stream}.write('x'*16384); sys.{stream}.flush()")

    def test_timeout_kills_descendant_in_same_process_group(self):
        code = "import subprocess,sys,time; subprocess.Popen([sys.executable,'-c',\"import time; time.sleep(1.0); open('late','w').write('bad')\"], stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL); time.sleep(5)"
        with self.assertRaises(subprocess.TimeoutExpired):
            self.run_python(code, timeout=0.25)
        time.sleep(1.1)
        self.assertFalse((self.path / "late").exists())

    def test_normal_exit_cleans_up_same_group_descendant(self):
        code = "import subprocess,sys; subprocess.Popen([sys.executable,'-c',\"import time; time.sleep(1.0); open('late-success','w').write('bad')\"], stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)"
        result = self.run_python(code)
        self.assertEqual(result.returncode, 0, result.stderr)
        time.sleep(1.1)
        self.assertFalse((self.path / "late-success").exists())

    def test_generated_pdf_size_limit_and_incomplete_output(self):
        path = self.path / "output.pdf"
        path.write_bytes(b"%PDF-1.4\n" + b"x" * 256 + b"\n%%EOF\n")
        with patch.object(worker, "MAX_INTERMEDIATE_PDF_BYTES", 128):
            with self.assertRaises(worker.ConversionLimitError):
                worker.read_generated_pdf(path)
        path.write_bytes(b"%PDF-1.4\n" + b"x" * 256)
        with self.assertRaises(worker.ConversionLimitError):
            worker.read_generated_pdf(path)

    def test_generated_pdf_symlink_and_fifo_rejected(self):
        target = self.path / "target"
        target.write_bytes(b"%PDF-1.4\n" + b"x" * 256 + b"\n%%EOF\n")
        link = self.path / "output.pdf"
        link.symlink_to(target)
        with self.assertRaises(OSError):
            worker.read_generated_pdf(link)
        link.unlink()
        os.mkfifo(link)
        with self.assertRaises(worker.ConversionLimitError):
            worker.read_generated_pdf(link)

    @unittest.skipUnless(shutil.which("gs"), "Ghostscript required; run in package image")
    def test_real_image_text_and_tiff_conversion(self):
        config = {"media": "iso_a4_210x297mm"}
        png = io.BytesIO()
        Image.new("RGB", (16, 16), "white").save(png, "PNG")
        tiff = io.BytesIO()
        Image.new("RGB", (16, 16), "white").save(tiff, "TIFF", save_all=True, append_images=[Image.new("RGB", (16, 16), "black")])
        for data, ext, count in [(png.getvalue(), ".png", 1), (b"first page\fsecond page", ".txt", 2), (tiff.getvalue(), ".tiff", 2)]:
            with self.subTest(extension=ext):
                pdf = worker.render_local_pdf(data, ext, config)
                self.assertIsNotNone(pdf)
                path = self.path / "converted.pdf"
                path.write_bytes(pdf)
                self.assertEqual(worker.pdf_page_count(str(path)), count)

    def test_malformed_image_is_not_converted(self):
        self.assertIsNone(worker.render_local_pdf(b"not an image", ".png", {}))

    @unittest.skipUnless(shutil.which("soffice") and shutil.which("gs"), "LibreOffice and Ghostscript required; run in package image")
    def test_real_docx_conversion(self):
        # A tiny self-contained OOXML document, not a user file.
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as z:
            z.writestr("[Content_Types].xml", '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/word/document.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"/></Types>')
            z.writestr("_rels/.rels", '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="word/document.xml"/></Relationships>')
            z.writestr("word/document.xml", '<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"><w:body><w:p><w:r><w:t>Cloud Print Bridge test</w:t></w:r></w:p><w:sectPr/></w:body></w:document>')
        pdf = worker.office_to_pdf("sample.docx", buf.getvalue())
        self.assertIsNotNone(pdf)
        path = self.path / "office.pdf"
        path.write_bytes(pdf)
        self.assertEqual(worker.pdf_page_count(str(path)), 1)

    @unittest.skipUnless(shutil.which("gs"), "Ghostscript required; run in package image")
    def test_real_page_selection_under_converter_limits(self):
        from reportlab.pdfgen import canvas
        buf = io.BytesIO()
        c = canvas.Canvas(buf)
        for i in range(3):
            c.drawString(72, 720, f"Page {i + 1}")
            c.showPage()
        c.save()
        pdf = worker.pdf_extract_selected_pages(buf.getvalue(), [(1, 1), (3, 3)])
        self.assertIsNotNone(pdf)
        path = self.path / "selected.pdf"
        path.write_bytes(pdf)
        self.assertEqual(worker.pdf_page_count(str(path)), 2)


if __name__ == "__main__":
    unittest.main()
