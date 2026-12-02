"""Local credential profiles. Only names are exposed to the browser."""
import json
import os
from uuid import uuid4
import sqlite3
from pathlib import Path

STORE = Path.home() / "Library" / "Application Support" / "快捷交易"


class Profiles:
    def __init__(self, path=None, vault=None):
        if vault is None:
            from keyring.backends.macOS import Keyring
            vault = Keyring()
        self.vault = vault
        self.service = "SwiftTrade Binance API"
        if path is None:
            STORE.mkdir(mode=0o700, parents=True, exist_ok=True)
            path = STORE / "profiles.sqlite3"
        os.close(os.open(path, os.O_CREAT | os.O_RDWR, 0o600))
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.execute("PRAGMA secure_delete=ON")
        self.db.execute("CREATE TABLE IF NOT EXISTS profiles(name TEXT PRIMARY KEY, api_key TEXT, secret TEXT)")
        self.db.execute("CREATE TABLE IF NOT EXISTS selection(id INTEGER PRIMARY KEY, name TEXT)")
        if "credential" not in {row[1] for row in self.db.execute("PRAGMA table_info(profiles)")}:
            self.db.execute("ALTER TABLE profiles ADD COLUMN credential TEXT")
        self.db.commit()
        for name,key,secret in self.db.execute("SELECT name,api_key,secret FROM profiles WHERE credential IS NULL").fetchall():
            reference = self.store_pair(key,secret)
            with self.db:
                self.db.execute("UPDATE profiles SET api_key='',secret='',credential=? WHERE name=?", (reference,name))

    def store_pair(self,key,secret):
        reference = uuid4().hex
        encoded = json.dumps([key,secret])
        self.vault.set_password(self.service,reference,encoded)
        if self.vault.get_password(self.service,reference)!=encoded:
            raise ValueError("钥匙串配置写入未确认")
        return reference

    def active(self):
        row = self.db.execute("SELECT name FROM selection WHERE id=1").fetchone()
        return row[0] if row else ""

    def view(self):
        return dict(names=[r[0] for r in self.db.execute("SELECT name FROM profiles ORDER BY name")],
                    active=self.active())

    def pair(self, name):
        if not name:
            return None
        row = self.db.execute("SELECT credential FROM profiles WHERE name=?", (name,)).fetchone()
        if not row:
            raise ValueError("找不到密钥配置")
        encoded = self.vault.get_password(self.service,row[0])
        if not encoded:
            raise ValueError("钥匙串中找不到此密钥配置")
        return tuple(json.loads(encoded))

    def add(self, name, key, secret):
        if not name or len(name)>64 or not key or not secret:
            raise ValueError("请输入有效名称、API Key 和 API Secret")
        reference = self.store_pair(key,secret)
        try:
            with self.db:
                self.db.execute("INSERT INTO profiles(name,api_key,secret,credential) VALUES(?,?,?,?)",(name,"","",reference))
        except sqlite3.IntegrityError:
            self.vault.delete_password(self.service,reference)
            raise ValueError("该名称已存在") from None

    def rename(self, name, new_name):
        if not new_name or len(new_name) > 64:
            raise ValueError("配置名称需为 1 至 64 个字符")
        try:
            with self.db:
                changed = self.db.execute("UPDATE profiles SET name=? WHERE name=?", (new_name, name))
                if not changed.rowcount:
                    raise ValueError("找不到密钥配置")
                self.db.execute("UPDATE selection SET name=? WHERE name=?", (new_name, name))
        except sqlite3.IntegrityError:
            raise ValueError("该名称已存在") from None

    def select(self,name):
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO selection VALUES(1,?)",(name,))

    def delete(self,name):
        if name == self.active():
            raise ValueError("请选择未启用的自定义密钥配置")
        row = self.db.execute("SELECT credential FROM profiles WHERE name=?",(name,)).fetchone()
        if row and self.vault.get_password(self.service,row[0]) is not None:
            self.vault.delete_password(self.service,row[0])
        with self.db:
            self.db.execute("DELETE FROM profiles WHERE name=?",(name,))
