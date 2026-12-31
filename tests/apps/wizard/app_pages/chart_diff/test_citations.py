from urllib.parse import unquote

from apps.wizard.app_pages.chart_diff.citations import create_text_fragment_url


def test_text_fragment_url_is_safe_in_a_markdown_link():
    """An excerpt can start or end inside parentheses, and an unbalanced one would end the markdown link early."""
    text = "(as you can see here) and there was no trend (or a well-hidden one"

    url = create_text_fragment_url("https://ourworldindata.org/article", text, link_text="here")

    base_url, fragment = url.split("#:~:text=")
    assert base_url == "https://ourworldindata.org/article"
    assert not set(fragment) & set("()- ")
    assert unquote(fragment) == text
