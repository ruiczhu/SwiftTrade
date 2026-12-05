#!/bin/zsh
set -e
cd "${0:A:h}"
if ! .venv/bin/python -c 'import sys; sys.exit(sys.version_info < (3, 10))' 2>/dev/null; then
  if ! python3 -c 'import sys; sys.exit(sys.version_info < (3, 10))'; then
    echo 'SwiftTrade 需要 Python 3.10 或更高版本。请安装后重新打开。'
    exit 1
  fi
  python3 -m venv .venv
fi
if ! .venv/bin/python -c 'from importlib.metadata import version; import webview, WebKit; import websockets.sync.client, python_socks; from keyring.backends.macOS import Keyring; assert version("websockets") == "16.1.1"'; then
  echo '正在安装 SwiftTrade 依赖…'
  .venv/bin/python -m pip install -r requirements.txt
fi
exec .venv/bin/python manual_trade.py
