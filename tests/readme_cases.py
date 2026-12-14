"""用开发环境运行 README 链接回归测试，不给安装包测试引入 Markdown 依赖。"""

import unittest

from package_check import ROOT, check_readme


class ReadmeTests(unittest.TestCase):
    prefix = "https://github.com/cdkcyxws/runrill/blob/main/"

    def setUp(self) -> None:
        self.readme = (ROOT / "README.md").read_bytes()

    def test_both_languages(self) -> None:
        for name in ("README.md", "README.zh-CN.md"):
            with self.subTest(name=name):
                check_readme(name, (ROOT / name).read_bytes())

    def test_code_examples_are_not_links(self) -> None:
        check_readme(
            "README.md", self.readme + b"\n\n" + b"`[x](missing)`\n\n~~~\n[x](missing)\n~~~\n"
        )

    def test_bad_targets(self) -> None:
        for link in (
            "[x](README.zh-CN.md)",
            "[x](../LICENSE)",
            "[x](/examples/jobs.py)",
            "[x][ref]\n\n[ref]: ./docs/operations.en.md",
            '<a href="LICENSE">license</a>',
            "![badge](images/badge.svg)",
            "[x](https://github.com/other/project/blob/main/LICENSE)",
            "[x](https://github.com/cdkcyxws/runrill/blob/other/LICENSE)",
            f"[x]({self.prefix}docs/missing.md)",
            f"[x]({self.prefix}license)",
        ):
            with self.subTest(link=link), self.assertRaisesRegex(ValueError, "无效文件路径"):
                check_readme("README.md", self.readme + b"\n\n" + link.encode())

    def test_missing_required_target(self) -> None:
        changed = self.readme.replace(
            (self.prefix + "LICENSE").encode(), (self.prefix + "README.zh-CN.md").encode()
        )
        with self.assertRaisesRegex(ValueError, "缺少链接"):
            check_readme("README.md", changed)


if __name__ == "__main__":
    unittest.main()
