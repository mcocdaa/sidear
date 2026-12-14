"""The same help is available before local configuration or audio setup."""

import pytest

from sidear import cli


@pytest.mark.parametrize(
    "topic", [None, "serve", "replay", "mcp", "read", "wait", "card", "speaker", "pair"]
)
def test_help_alias_uses_native_help_without_dotenv(topic, monkeypatch, capsys):
    monkeypatch.setattr(cli, "load_dotenv", lambda: pytest.fail("help read local configuration"))
    command = [topic] if topic else []
    with pytest.raises(SystemExit) as result:
        cli.main([*command, "--help"])
    assert result.value.code == 0
    native = capsys.readouterr().out
    assert cli.main(["help", *command]) == 0
    assert capsys.readouterr().out == native
    if topic in {"serve", "replay", "mcp"}:
        assert "uv run --frozen --extra speakers" in native
        assert "--asr deepseek-diarized" in native
    if topic == "serve":
        assert "http://127.0.0.1:8765/" in native
        assert "sidear-io-windows-x86_64.exe" in native and "sidear-io-linux-x86_64" in native


def test_version_and_unknown_help_topic_do_not_load_dotenv(monkeypatch, capsys):
    monkeypatch.setattr(cli, "load_dotenv", lambda: pytest.fail("read local configuration"))
    with pytest.raises(SystemExit) as version:
        cli.main(["--version"])
    assert version.value.code == 0
    assert cli.__version__ in capsys.readouterr().out
    with pytest.raises(SystemExit) as invalid:
        cli.main(["help", "missing-command"])
    assert invalid.value.code == 2
    assert "invalid choice" in capsys.readouterr().err


def test_help_after_positional_separator_remains_card_text(monkeypatch):
    calls = []
    monkeypatch.setattr(cli, "load_dotenv", lambda: calls.append("env"))

    async def card(args):
        calls.extend((args.title, args.body))
        return 0

    monkeypatch.setattr(cli, "_run_card", card)
    assert cli.main(["card", "--", "--help", "body"]) == 0
    assert calls == ["env", "--help", "body"]
