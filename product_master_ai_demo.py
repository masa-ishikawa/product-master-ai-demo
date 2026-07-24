#!/usr/bin/env python3
"""
Product master AI demo.

Run:
  python product_master_ai_demo.py

Merged demo for public product enrichment and supplier data mapping.
"""

from __future__ import annotations

import csv
import io
import json
import math
import os
import re
import ssl
import statistics
import threading
import time
import unicodedata
import zipfile
import html as html_lib
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from difflib import SequenceMatcher
from hashlib import blake2b
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urljoin
from urllib.request import Request, urlopen
import xml.etree.ElementTree as ET

from flask import Flask, Response, abort, jsonify, render_template, request

try:
    from langchain_oci import ChatOCIGenAI
    from langchain_core.messages import HumanMessage
except Exception:
    ChatOCIGenAI = None
    HumanMessage = None

try:
    import certifi
except Exception:
    certifi = None

try:
    from lxml import html as lxml_html
except Exception:
    lxml_html = None

try:
    import oci
except Exception:
    oci = None


DEFAULT_JAN = "4549995677539"
DEFAULT_PORT = int(os.getenv("PRODUCT_ENRICHMENT_DEMO_PORT", "5010"))
USER_AGENT = "ProductSearchDemo/0.1"
COMPARTMENT_ID = os.getenv("OCI_COMPARTMENT_ID", "").strip()
ENDPOINT_CHAT = os.getenv(
    "OCI_GENAI_ENDPOINT",
    "https://inference.generativeai.us-chicago-1.oci.oraclecloud.com",
)
ENDPOINT_EMBED = os.getenv(
    "OCI_GENAI_EMBED_ENDPOINT",
    "https://inference.generativeai.ap-osaka-1.oci.oraclecloud.com",
)
CHAT_MODEL_ID = os.getenv("OCI_CHAT_MODEL_ID", "xai.grok-4.3")
GENAI_MAX_TOKENS = int(os.getenv("OCI_GENAI_MAX_TOKENS", "16000"))
OCI_AUTH_TYPE = os.getenv("OCI_AUTH_TYPE", "API_KEY").strip().upper()
OCI_AUTH_PROFILE = os.getenv("OCI_CONFIG_PROFILE", "DEFAULT").strip()
OCI_AUTH_FILE_LOCATION = os.path.expanduser(os.getenv("OCI_CONFIG_FILE", "~/.oci/config"))
# Keep the API-key path identical to the original demo. Passing an explicit
# config path/profile through langchain-oci can fail even when they point to
# the default OCI configuration. Instance/resource principals need the
# explicit auth type and do not read ~/.oci/config.
OCI_CHAT_AUTH = (
    {"auth_type": "API_KEY"}
    if OCI_AUTH_TYPE == "API_KEY"
    else {"auth_type": OCI_AUTH_TYPE}
)


def oci_sdk_auth_kwargs() -> dict[str, Any]:
    """Build OCI SDK authentication arguments for the embedding client."""
    if oci is None:
        raise RuntimeError("OCI SDK is unavailable")
    if OCI_AUTH_TYPE == "INSTANCE_PRINCIPAL":
        return {
            "config": {},
            "signer": oci.auth.signers.InstancePrincipalsSecurityTokenSigner(),
        }
    if OCI_AUTH_TYPE == "RESOURCE_PRINCIPAL":
        return {
            "config": {},
            "signer": oci.auth.signers.get_resource_principals_signer(),
        }
    return {
        "config": oci.config.from_file(
            OCI_AUTH_FILE_LOCATION,
            profile_name=OCI_AUTH_PROFILE,
        ),
    }


GENAI_ENABLED = os.getenv("PRODUCT_SEARCH_GENAI", "1").strip().lower() not in ("0", "false", "no", "off")
AMAZON_ENABLED = os.getenv("PRODUCT_SEARCH_AMAZON", "1").strip().lower() not in ("0", "false", "no", "off")
AMAZON_TIMEOUT = float(os.getenv("PRODUCT_SEARCH_AMAZON_TIMEOUT", "8"))
YODOBASHI_ENABLED = os.getenv("PRODUCT_SEARCH_YODOBASHI", "0").strip().lower() in ("1", "true", "yes", "on")
CATEGORY_OPTIONS = [
    "スマートフォン・携帯電話 > SIMフリー端末",
    "生活家電 > 洗濯機 > 全自動洗濯機",
    "ゲーム > ゲーム機本体",
    "オーディオ > ヘッドホン・イヤホン",
    "医薬品・医薬部外品 > のど・口中薬",
    "ヘルスケア > 衛生用品",
    "食品・飲料 > ソフトドリンク",
    "食品・飲料 > 菓子・スナック",
    "本・雑誌 > 書籍",
    "日用品 > オーラルケア",
    "キッチン用品・食器 > 和食器",
    "その他",
]


def build_ssl_context() -> ssl.SSLContext:
    if certifi is not None:
        return ssl.create_default_context(cafile=certifi.where())
    return ssl._create_unverified_context()


HTTP_CONTEXT = build_ssl_context()


def get_oci_public_ip() -> str:
    """Best-effort lookup of this OCI instance's public IPv4 address.

    IMDS is only reachable from an OCI Compute instance.  If the metadata
    payload does not expose a public IP directly, use the primary VNIC ID with
    the application's existing OCI authentication.  Failure is deliberately
    silent because this is only a startup-log convenience.
    """
    metadata_url = "http://169.254.169.254/opc/v2/vnics/"
    try:
        request = Request(metadata_url, headers={"Authorization": "Bearer Oracle"})
        with urlopen(request, timeout=0.4) as response:
            vnics = json.loads(response.read().decode("utf-8"))
    except Exception:
        return ""

    if not isinstance(vnics, list):
        return ""
    for vnic in vnics:
        if not isinstance(vnic, dict):
            continue
        public_ip = str(vnic.get("publicIp") or vnic.get("public_ip") or "").strip()
        if public_ip:
            return public_ip

    vnic_id = next(
        (
            str(vnic.get("vnicId") or "").strip()
            for vnic in vnics
            if isinstance(vnic, dict) and str(vnic.get("vnicId") or "").strip()
        ),
        "",
    )
    if not vnic_id or oci is None:
        return ""
    try:
        client = oci.core.VirtualNetworkClient(
            **oci_sdk_auth_kwargs(),
            timeout=(0.4, 2),
            retry_strategy=oci.retry.NoneRetryStrategy(),
        )
        return str(client.get_vnic(vnic_id).data.public_ip or "").strip()
    except Exception:
        return ""


def public_demo_url(port: int) -> str:
    configured_host = os.getenv("PRODUCT_MASTER_DEMO_PUBLIC_HOST", "").strip()
    host = configured_host or get_oci_public_ip()
    if not host:
        return ""
    if host.startswith("http://") or host.startswith("https://"):
        return host.rstrip("/")
    return f"http://{host}:{port}"


HTML = r"""<!doctype html>
<html lang="ja">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Product Search Demo</title>
  <style>
    :root {
      color-scheme: light;
      --bg: #f7f5f2;
      --panel: #ffffff;
      --panel-2: #fdfcfb;
      --ink: #1f1f1f;
      --muted: #6f6b67;
      --line: #ded8d2;
      --accent: #c74634;
      --accent-2: #8f2b22;
      --accent-weak: rgba(199, 70, 52, .10);
      --warn: #9a5b00;
      --bad: #b42318;
      --ok: #2f6b4f;
      --shadow: 0 18px 42px rgba(68, 46, 36, .14);
    }

    * { box-sizing: border-box; }
    body {
      margin: 0;
      min-height: 100vh;
      background:
        linear-gradient(180deg, #fffefd 0%, var(--bg) 48%, #eee9e3 100%);
      color: var(--ink);
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
      letter-spacing: 0;
    }
    body::before {
      content: "";
      position: fixed;
      inset: 0;
      pointer-events: none;
      background:
        linear-gradient(135deg, #9e2f24 0%, #c74634 54%, #b63a2d 100%) top / 100% 224px no-repeat,
        linear-gradient(rgba(199, 70, 52, .055) 1px, transparent 1px),
        linear-gradient(90deg, rgba(199, 70, 52, .045) 1px, transparent 1px);
      background-size: 100% 224px, 46px 46px, 46px 46px;
      opacity: 1;
    }
    main {
      position: relative;
      max-width: 1240px;
      margin: 0 auto;
      padding: 34px 20px 48px;
    }
    header {
      display: flex;
      justify-content: space-between;
      gap: 18px;
      align-items: center;
      margin-bottom: 22px;
      min-height: 126px;
      padding: 26px 28px;
      background: linear-gradient(135deg, #ad3328, #c74634 58%, #8f2b22);
      color: #fff;
      border: 1px solid rgba(255, 255, 255, .22);
      border-radius: 8px;
      box-shadow: 0 18px 44px rgba(98, 26, 18, .28);
    }
    h1 {
      margin: 0 0 6px;
      font-size: 30px;
      line-height: 1.2;
      font-weight: 800;
    }
    .lead {
      margin: 0;
      color: rgba(255, 255, 255, .86);
      font-size: 14px;
      line-height: 1.5;
    }
    .badge {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      min-height: 28px;
      border: 1px solid rgba(255, 255, 255, .35);
      border-radius: 8px;
      padding: 4px 10px;
      background: rgba(255, 255, 255, .16);
      color: #fff;
      font-size: 12px;
      white-space: nowrap;
    }
    .searchbar {
      display: grid;
      grid-template-columns: minmax(180px, 1fr) auto;
      gap: 12px;
      margin: 18px 0 18px;
      background: rgba(255, 255, 255, .96);
      border: 1px solid var(--line);
      border-radius: 8px;
      padding: 14px;
      box-shadow: var(--shadow);
    }
    .presets {
      grid-column: 1 / -1;
      display: flex;
      align-items: center;
      gap: 8px;
      flex-wrap: wrap;
      padding-top: 2px;
    }
    .preset-label {
      color: var(--muted);
      font-size: 12px;
      margin-right: 2px;
    }
    .preset-button {
      min-height: 32px;
      border: 1px solid var(--line);
      border-radius: 999px;
      padding: 0 12px;
      background: #fff;
      color: #514b46;
      font-size: 12px;
      font-weight: 650;
    }
    .preset-button:hover,
    .preset-button.active {
      border-color: rgba(199, 70, 52, .72);
      background: var(--accent-weak);
      color: var(--accent-2);
    }
    label {
      display: block;
      color: var(--muted);
      font-size: 12px;
      margin-bottom: 5px;
    }
    input {
      width: 100%;
      min-height: 42px;
      border: 1px solid var(--line);
      border-radius: 8px;
      padding: 8px 12px;
      font-size: 18px;
      font-variant-numeric: tabular-nums;
      background: #fff;
      color: var(--ink);
      outline: none;
    }
    input:focus {
      border-color: rgba(199, 70, 52, .82);
      box-shadow: 0 0 0 3px rgba(199, 70, 52, .14);
    }
    button {
      align-self: end;
      min-height: 42px;
      border: 0;
      border-radius: 8px;
      padding: 0 18px;
      background: linear-gradient(135deg, #c74634, #9f3026);
      color: #fff;
      font-weight: 700;
      cursor: pointer;
    }
    button:disabled {
      opacity: .55;
      cursor: wait;
    }
    .grid {
      display: grid;
      grid-template-columns: minmax(300px, 430px) minmax(0, 1fr);
      gap: 18px;
      align-items: start;
    }
    .panel {
      background: rgba(255, 255, 255, .98);
      border: 1px solid var(--line);
      border-radius: 8px;
      box-shadow: var(--shadow);
    }
    .panel h2 {
      margin: 0;
      padding: 16px 16px 0;
      font-size: 16px;
      line-height: 1.35;
    }
    .product {
      overflow: hidden;
    }
    .product-image {
      width: 100%;
      aspect-ratio: 4 / 3;
      background: #fbfaf8;
      display: flex;
      align-items: center;
      justify-content: center;
      border-bottom: 1px solid var(--line);
      color: var(--muted);
      font-size: 13px;
      text-align: center;
      padding: 18px;
    }
    .product-image img {
      width: 100%;
      height: 100%;
      object-fit: contain;
      display: block;
    }
    .product-body {
      padding: 18px;
    }
    .product-name {
      margin: 0 0 10px;
      font-size: 20px;
      line-height: 1.35;
      font-weight: 750;
    }
    .meta {
      display: grid;
      grid-template-columns: 96px minmax(0, 1fr);
      gap: 8px 10px;
      font-size: 13px;
      margin-top: 12px;
    }
    .meta dt {
      color: var(--muted);
    }
    .meta dd {
      margin: 0;
      overflow-wrap: anywhere;
    }
    .confidence {
      display: flex;
      align-items: center;
      gap: 8px;
      margin: 12px 0;
    }
    .bar {
      flex: 1;
      height: 9px;
      background: #eee8e2;
      border-radius: 999px;
      overflow: hidden;
    }
    .bar span {
      display: block;
      height: 100%;
      background: linear-gradient(90deg, var(--accent), #d98b3a);
      width: 0;
    }
    .tabs {
      display: flex;
      gap: 6px;
      padding: 12px 12px 0;
      border-bottom: 1px solid var(--line);
      flex-wrap: wrap;
      background: #f7f3ef;
    }
    .tab {
      min-height: 34px;
      border: 1px solid var(--line);
      background: #fff;
      color: #514b46;
      font-weight: 600;
      padding: 0 12px;
    }
    .tab.active {
      background: var(--accent-weak);
      border-color: rgba(199, 70, 52, .64);
      color: var(--accent-2);
    }
    .content {
      padding: 14px;
    }
    .cards {
      display: grid;
      gap: 10px;
    }
    .card {
      border: 1px solid var(--line);
      border-radius: 8px;
      padding: 12px;
      background: #fff;
    }
    .candidate-row {
      display: grid;
      grid-template-columns: 86px minmax(0, 1fr);
      gap: 12px;
      align-items: start;
    }
    .candidate-thumb {
      width: 86px;
      aspect-ratio: 1;
      border: 1px solid var(--line);
      border-radius: 8px;
      background: #fbfaf8;
      display: flex;
      align-items: center;
      justify-content: center;
      color: var(--muted);
      font-size: 11px;
      overflow: hidden;
    }
    .candidate-thumb img {
      width: 100%;
      height: 100%;
      object-fit: contain;
    }
    .card-title {
      display: flex;
      justify-content: space-between;
      gap: 8px;
      margin-bottom: 6px;
      font-weight: 700;
    }
    .pill {
      border-radius: 999px;
      background: #f1ebe6;
      color: #514b46;
      padding: 3px 8px;
      font-size: 12px;
      white-space: nowrap;
      height: fit-content;
    }
    .snippet {
      color: var(--muted);
      font-size: 13px;
      line-height: 1.5;
      margin: 6px 0 0;
    }
    a {
      color: var(--accent);
      text-decoration: none;
      overflow-wrap: anywhere;
    }
    a:hover { text-decoration: underline; }
    .status-list {
      display: grid;
      gap: 8px;
    }
    .status {
      display: flex;
      justify-content: space-between;
      gap: 8px;
      padding: 9px 10px;
      border: 1px solid var(--line);
      border-radius: 8px;
      font-size: 13px;
      background: #fff;
    }
    .status.ok { border-color: rgba(47, 107, 79, .36); color: var(--ok); }
    .status.warn { border-color: rgba(154, 91, 0, .36); color: var(--warn); }
    .status.bad { border-color: rgba(180, 35, 24, .42); color: var(--bad); }
    .loading {
      padding: 18px;
      color: var(--muted);
      border: 1px solid var(--line);
      border-radius: 8px;
      background: rgba(255, 255, 255, .94);
    }
    .progress-panel {
      display: grid;
      gap: 12px;
      margin-bottom: 18px;
      padding: 16px;
      border: 1px solid var(--line);
      border-radius: 8px;
      background: rgba(255, 255, 255, .96);
      box-shadow: var(--shadow);
    }
    .progress-head {
      display: grid;
      grid-template-columns: 28px minmax(0, 1fr);
      gap: 10px;
      align-items: center;
    }
    .progress-title {
      margin: 0 0 2px;
      font-size: 14px;
      font-weight: 750;
    }
    .progress-detail {
      margin: 0;
      color: var(--muted);
      font-size: 13px;
      line-height: 1.45;
    }
    .spinner {
      width: 24px;
      height: 24px;
      border-radius: 999px;
      border: 3px solid rgba(199, 70, 52, .16);
      border-top-color: var(--accent);
      animation: spin .8s linear infinite;
    }
    .spinner.done {
      border-color: rgba(47, 107, 79, .42);
      animation: none;
      position: relative;
    }
    .spinner.done::after {
      content: "";
      position: absolute;
      width: 8px;
      height: 13px;
      border-right: 3px solid var(--ok);
      border-bottom: 3px solid var(--ok);
      transform: rotate(45deg);
      left: 6px;
      top: 2px;
    }
    .progress-steps {
      display: grid;
      grid-template-columns: repeat(4, minmax(0, 1fr));
      gap: 8px;
    }
    .progress-step {
      min-height: 54px;
      border: 1px solid var(--line);
      border-radius: 8px;
      padding: 9px 10px;
      background: #fff;
    }
    .progress-step strong {
      display: block;
      margin-bottom: 4px;
      font-size: 12px;
    }
    .progress-step span {
      display: block;
      color: var(--muted);
      font-size: 12px;
      line-height: 1.35;
    }
    .progress-step.active {
      border-color: rgba(199, 70, 52, .64);
      background: var(--accent-weak);
    }
    .progress-step.done {
      border-color: rgba(47, 107, 79, .28);
    }
    .progress-step.error {
      border-color: rgba(180, 35, 24, .42);
    }
    @keyframes spin {
      to { transform: rotate(360deg); }
    }
    .empty {
      padding: 16px;
      color: var(--muted);
      border: 1px dashed var(--line);
      border-radius: 8px;
      background: #fff;
      font-size: 13px;
      line-height: 1.5;
    }
    .mono {
      font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
    }
    pre.mono {
      max-height: 620px;
      overflow: auto;
      white-space: pre-wrap;
      word-break: break-word;
    }
    @media (max-width: 820px) {
      header { align-items: flex-start; flex-direction: column; }
      .searchbar { grid-template-columns: 1fr; }
      .grid { grid-template-columns: 1fr; }
      .progress-steps { grid-template-columns: 1fr; }
      button { width: 100%; }
    }
  </style>
</head>
<body>
  <main>
    <header>
      <div>
        <h1>Product Search Demo</h1>
        <p class="lead">JANコードから公開ECページを検索し、Web候補を先に表示してからAI整理結果を追記します。</p>
      </div>
      <span class="badge">OCI Generative AI / Gemini 2.5 Flash</span>
    </header>

    <section class="searchbar">
      <div>
        <label for="jan">JANコード</label>
        <input id="jan" value="4549995677539" inputmode="numeric" autocomplete="off" />
      </div>
      <button id="run">検索して候補生成</button>
      <div class="presets" aria-label="JANプリセット">
        <span class="preset-label">プリセット</span>
        <button class="preset-button active" data-jan="4549995677539" type="button">iPhone 17e</button>
        <button class="preset-button" data-jan="4571495433988" type="button">洗濯機</button>
        <button class="preset-button" data-jan="4902370548495" type="button">Switch</button>
        <button class="preset-button" data-jan="4548736132566" type="button">ヘッドホン</button>
        <button class="preset-button" data-jan="4902102072618" type="button">コーラ</button>
        <button class="preset-button" data-jan="4901330504250" type="button">ポテチ</button>
        <button class="preset-button" data-jan="9784873115658" type="button">書籍</button>
      </div>
    </section>

    <div id="message" class="loading">検索ボタンを押すとデモを開始します。</div>
    <div id="progress" class="progress-panel" style="display:none">
      <div class="progress-head">
        <span id="progressSpinner" class="spinner"></span>
        <div>
          <p id="progressTitle" class="progress-title">準備中</p>
          <p id="progressDetail" class="progress-detail">JANコードを確認しています。</p>
        </div>
      </div>
      <div id="progressSteps" class="progress-steps"></div>
    </div>

    <section id="result" class="grid" style="display:none">
      <article class="panel product">
        <div id="productImage" class="product-image">画像候補をここに表示</div>
        <div class="product-body">
          <p id="productName" class="product-name">-</p>
          <div class="confidence">
            <span id="confidenceText" class="pill">0%</span>
            <div class="bar"><span id="confidenceBar"></span></div>
          </div>
          <dl class="meta">
            <dt>JAN</dt><dd id="metaJan" class="mono">-</dd>
            <dt>メーカー</dt><dd id="metaMaker">-</dd>
            <dt>カテゴリ</dt><dd id="metaCategory">-</dd>
            <dt>採用元</dt><dd id="metaSource">-</dd>
            <dt>根拠URL</dt><dd id="metaUrl">-</dd>
          </dl>
        </div>
      </article>

      <article class="panel">
        <div class="tabs">
          <button class="tab active" data-tab="candidates">Web取得候補</button>
          <button class="tab" data-tab="ai">AI整理結果</button>
          <button class="tab" data-tab="evidence">Web根拠</button>
          <button class="tab" data-tab="json">JSON</button>
        </div>
        <div class="content">
          <div id="tab-candidates" class="tabpane"></div>
          <div id="tab-ai" class="tabpane" style="display:none"></div>
          <div id="tab-evidence" class="tabpane" style="display:none"></div>
          <div id="tab-json" class="tabpane" style="display:none"></div>
        </div>
      </article>
    </section>
  </main>

  <script>
    const runButton = document.getElementById("run");
    const janInput = document.getElementById("jan");
    const message = document.getElementById("message");
    const progress = document.getElementById("progress");
    const progressSpinner = document.getElementById("progressSpinner");
    const progressTitle = document.getElementById("progressTitle");
    const progressDetail = document.getElementById("progressDetail");
    const progressSteps = document.getElementById("progressSteps");
    const result = document.getElementById("result");
    let lastPayload = null;
    let activeRunId = 0;

    const STEP_LABELS = {
      input: "入力確認",
      web: "Web検索",
      render: "候補表示",
      ai: "AI整理"
    };
    const STEP_TEXT = {
      input: {
        pending: "待機中",
        active: "JANコードを確認",
        done: "形式確認済み",
        error: "形式に注意"
      },
      web: {
        pending: "待機中",
        active: "公開ECページを取得",
        done: "候補取得済み",
        error: "取得失敗"
      },
      render: {
        pending: "待機中",
        active: "画面に反映中",
        done: "Web候補を表示済み",
        error: "表示失敗"
      },
      ai: {
        pending: "Web候補待ち",
        active: "説明・仕様・カテゴリを整理",
        done: "整理完了",
        error: "整理失敗"
      }
    };

    document.querySelectorAll(".preset-button").forEach((button) => {
      button.addEventListener("click", () => {
        janInput.value = button.dataset.jan || "";
        updatePresetState();
      });
    });

    document.querySelectorAll(".tab").forEach((button) => {
      button.addEventListener("click", () => activateTab(button.dataset.tab));
    });

    runButton.addEventListener("click", enrich);
    janInput.addEventListener("keydown", (event) => {
      if (event.key === "Enter") enrich();
    });
    janInput.addEventListener("input", updatePresetState);

    function updatePresetState() {
      const jan = janInput.value.trim();
      document.querySelectorAll(".preset-button").forEach((button) => {
        button.classList.toggle("active", button.dataset.jan === jan);
      });
    }

    async function enrich() {
      const jan = janInput.value.trim();
      if (!jan) return;
      const runId = Date.now();
      activeRunId = runId;
      updatePresetState();
      runButton.disabled = true;
      message.style.display = "none";
      result.style.display = "none";
      setProgress(
        "入力を確認中",
        "JANコードを正規化し、検索できる形式か確認しています。",
        { input: "active", web: "pending", render: "pending", ai: "pending" }
      );
      try {
        setProgress(
          "Web検索中",
          "楽天市場・Yahoo!ショッピング・Amazon.co.jpの公開検索ページから商品名・画像・根拠URLを取得しています。",
          { input: "done", web: "active", render: "pending", ai: "pending" }
        );
        const searchRes = await fetch(`/api/search?jan=${encodeURIComponent(jan)}`);
        const payload = await searchRes.json();
        if (!searchRes.ok) throw new Error(payload.error || "Web検索に失敗しました。");
        if (runId !== activeRunId) return;
        payload.ai_enrichment = {
          status: "pending",
          message: "Web候補をもとに、説明文・仕様・カテゴリ候補をAIで整理しています。"
        };
        payload.genai_used = false;
        lastPayload = payload;

        setProgress(
          "Web候補を表示中",
          "取得できた商品候補を画面に反映しています。AI整理結果は後から更新します。",
          { input: "done", web: "done", render: "active", ai: "pending" }
        );
        render(payload);
        activateTab("candidates");
        setProgress(
          "AI整理中",
          `Web候補 ${payload.candidates?.length || 0} 件を先に表示しました。OCI Generative AIでサマリを作成しています。`,
          { input: "done", web: "done", render: "done", ai: "active" }
        );

        const aiRes = await fetch("/api/ai-enrich", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            jan: payload.jan,
            product: payload.product,
            candidates: payload.candidates || [],
            web_evidence: payload.web_evidence || []
          })
        });
        const aiPayload = await aiRes.json();
        if (!aiRes.ok) throw new Error(aiPayload.error || "AI整理に失敗しました。");
        if (runId !== activeRunId) return;

        lastPayload.ai_enrichment = aiPayload.ai_enrichment || {};
        lastPayload.genai_used = lastPayload.ai_enrichment.status === "ok";
        if (aiPayload.product_patch && lastPayload.product) {
          Object.assign(lastPayload.product, aiPayload.product_patch);
        }
        if (aiPayload.source_status) {
          lastPayload.source_status = [...(lastPayload.source_status || []), ...aiPayload.source_status];
        }
        render(lastPayload);
        setProgress(
          "完了",
          "Web候補の表示とAI整理結果の作成が完了しました。",
          { input: "done", web: "done", render: "done", ai: lastPayload.genai_used ? "done" : "error" },
          lastPayload.genai_used ? "done" : "active"
        );
      } catch (err) {
        if (runId !== activeRunId) return;
        if (lastPayload) {
          lastPayload.ai_enrichment = {
            status: "error",
            error: String(err)
          };
          render(lastPayload);
        } else {
          message.textContent = `エラー: ${err}`;
          message.style.display = "block";
        }
        setProgress(
          "処理でエラー",
          String(err),
          { input: "done", web: lastPayload ? "done" : "error", render: lastPayload ? "done" : "pending", ai: "error" },
          "active"
        );
      } finally {
        if (runId === activeRunId) runButton.disabled = false;
      }
    }

    function activateTab(name) {
      document.querySelectorAll(".tab").forEach((button) => {
        button.classList.toggle("active", button.dataset.tab === name);
      });
      document.querySelectorAll(".tabpane").forEach((pane) => {
        pane.style.display = pane.id === `tab-${name}` ? "block" : "none";
      });
    }

    function setProgress(title, detail, states, mode = "active") {
      progress.style.display = "grid";
      progressTitle.textContent = title;
      progressDetail.textContent = detail;
      progressSpinner.className = mode === "done" ? "spinner done" : "spinner";
      const order = ["input", "web", "render", "ai"];
      progressSteps.innerHTML = order.map((key) => {
        const state = states[key] || "pending";
        return `<div class="progress-step ${escapeAttr(state)}">
          <strong>${escapeHtml(STEP_LABELS[key])}</strong>
          <span>${escapeHtml(STEP_TEXT[key][state] || STEP_TEXT[key].pending)}</span>
        </div>`;
      }).join("");
    }

    function render(payload) {
      const product = payload.product || {};
      message.style.display = "none";
      result.style.display = "grid";

      const image = document.getElementById("productImage");
      if (product.image_url) {
        image.innerHTML = `<img alt="商品画像候補" src="${escapeAttr(product.image_url)}">`;
      } else {
        image.textContent = "画像候補なし";
      }
      document.getElementById("productName").textContent = product.name || "商品名候補なし";
      const confidence = Math.max(0, Math.min(100, Math.round(product.confidence || 0)));
      document.getElementById("confidenceText").textContent = `${confidence}%`;
      document.getElementById("confidenceBar").style.width = `${confidence}%`;
      document.getElementById("metaJan").textContent = product.jan || payload.jan || "-";
      document.getElementById("metaMaker").textContent = product.maker || "-";
      document.getElementById("metaCategory").textContent = product.category || "-";
      document.getElementById("metaSource").textContent = product.source || "-";
      document.getElementById("metaUrl").innerHTML = product.url ? `<a href="${escapeAttr(product.url)}" target="_blank" rel="noreferrer">${escapeHtml(product.url)}</a>` : "-";

      document.getElementById("tab-candidates").innerHTML = renderCandidates(payload.candidates || []);
      document.getElementById("tab-ai").innerHTML = renderAi(payload.ai_enrichment || {});
      document.getElementById("tab-evidence").innerHTML = renderEvidence(payload.web_evidence || []);
      document.getElementById("tab-json").innerHTML = `<pre class="card mono">${escapeHtml(JSON.stringify(payload, null, 2))}</pre>`;
    }

    function renderCandidates(candidates) {
      if (!candidates.length) {
        return `<div class="empty">実検索で商品候補を取得できませんでした。JANを変えて再検索してください。</div>`;
      }
      return `<div class="cards">${candidates.map((c) => `
        <div class="card">
          <div class="candidate-row">
            <div class="candidate-thumb">${c.image_url ? `<img alt="" src="${escapeAttr(c.image_url)}">` : "No image"}</div>
            <div>
              <div class="card-title">
                <span>${escapeHtml(c.name || "-")}</span>
                <span class="pill">${Math.round(c.confidence || 0)}%</span>
              </div>
              <p class="snippet">${escapeHtml(c.description || "説明候補なし")}</p>
              <dl class="meta">
                <dt>ソース</dt><dd>${escapeHtml(c.source || "-")}</dd>
                <dt>カテゴリ</dt><dd>${escapeHtml(c.category || "-")}</dd>
                <dt>画像</dt><dd>${c.image_url ? `<a href="${escapeAttr(c.image_url)}" target="_blank" rel="noreferrer">画像URL</a>` : "-"}</dd>
                <dt>URL</dt><dd>${c.url ? `<a href="${escapeAttr(c.url)}" target="_blank" rel="noreferrer">${escapeHtml(c.url)}</a>` : "-"}</dd>
              </dl>
            </div>
          </div>
        </div>`).join("")}</div>`;
    }

    function renderEvidence(items) {
      if (!items.length) {
        return `<div class="empty">根拠URLはまだありません。商品候補が取得できると、参照元の公開ページを表示します。</div>`;
      }
      return `<div class="cards">${items.map((e) => `
        <div class="card">
          <div class="card-title">
            <span>${escapeHtml(e.title || "-")}</span>
            <span class="pill">${escapeHtml(e.source || "web")}</span>
          </div>
          <p class="snippet">${escapeHtml(e.snippet || "")}</p>
          ${e.url ? `<a href="${escapeAttr(e.url)}" target="_blank" rel="noreferrer">${escapeHtml(e.url)}</a>` : ""}
        </div>`).join("")}</div>`;
    }

    function renderAi(ai) {
      if (ai && ai.status === "pending") {
        return `<div class="empty">${escapeHtml(ai.message || "AIで説明文・仕様・カテゴリ候補を整理しています。")}</div>`;
      }
      if (!ai || ai.status === "skipped") {
        return `<div class="empty">${escapeHtml(ai.message || "Web候補が取得できた場合にAI整理結果を表示します。")}</div>`;
      }
      if (ai.status === "error") {
        return `<div class="empty">AI整理に失敗しました。${escapeHtml(ai.error || "")}</div>`;
      }
      const result = ai.result || {};
      const specs = result.specifications || {};
      const categories = result.category_candidates || [];
      const evidence = result.evidence || [];
      return `
        <div class="cards">
          <div class="card">
            <div class="card-title">
              <span>${escapeHtml(result.identified_product || "商品特定候補")}</span>
              <span class="pill">${Math.round(Number(result.confidence || 0) * 100)}%</span>
            </div>
            <dl class="meta">
              <dt>メーカー</dt><dd>${escapeHtml(result.maker || "-")}</dd>
              <dt>型番</dt><dd>${escapeHtml(result.model_number || "-")}</dd>
              <dt>JAN</dt><dd class="mono">${escapeHtml(result.jan_code || "-")}</dd>
              <dt>根拠理由</dt><dd>${escapeHtml(result.reason || "-")}</dd>
            </dl>
          </div>
          <div class="card">
            <div class="card-title"><span>説明文候補</span><span class="pill">AI</span></div>
            <p class="snippet">${escapeHtml(result.description_candidate || "説明文候補なし")}</p>
          </div>
          <div class="card">
            <div class="card-title"><span>仕様候補</span><span class="pill">${Object.keys(specs).length}項目</span></div>
            ${renderKeyValues(specs)}
          </div>
          <div class="card">
            <div class="card-title"><span>カテゴリ候補</span><span class="pill">Top ${categories.length}</span></div>
            ${categories.length ? categories.map((c) => `
              <p class="snippet"><strong>${escapeHtml(c.category || "-")}</strong> ${Math.round(Number(c.confidence || 0) * 100)}%<br>${escapeHtml(c.reason || "")}</p>
            `).join("") : `<p class="snippet">カテゴリ候補なし</p>`}
          </div>
          <div class="card">
            <div class="card-title"><span>根拠URL</span><span class="pill">${evidence.length}</span></div>
            ${evidence.length ? evidence.map((e) => `
              <p class="snippet">${escapeHtml(e.source || "source")}:
                <a href="${escapeAttr(e.url || "#")}" target="_blank" rel="noreferrer">${escapeHtml(e.url || "-")}</a>
              </p>
            `).join("") : `<p class="snippet">根拠URLなし</p>`}
          </div>
        </div>`;
    }

    function renderKeyValues(values) {
      const entries = Object.entries(values || {});
      if (!entries.length) return `<p class="snippet">仕様候補なし</p>`;
      return `<dl class="meta">${entries.map(([key, value]) => `
        <dt>${escapeHtml(key)}</dt><dd>${escapeHtml(value)}</dd>
      `).join("")}</dl>`;
    }

    function escapeHtml(value) {
      return String(value ?? "")
        .replaceAll("&", "&amp;")
        .replaceAll("<", "&lt;")
        .replaceAll(">", "&gt;")
        .replaceAll('"', "&quot;")
        .replaceAll("'", "&#039;");
    }

    function escapeAttr(value) {
      return escapeHtml(value).replaceAll("`", "&#096;");
    }

    window.addEventListener("load", updatePresetState);
  </script>
</body>
</html>
"""


@dataclass
class SourceStatus:
    source: str
    level: str
    message: str


@dataclass
class Candidate:
    name: str
    source: str
    confidence: float
    image_url: str = ""
    url: str = ""
    description: str = ""
    maker: str = ""
    jan: str = ""
    category: str = ""
    raw: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "source": self.source,
            "confidence": round(self.confidence, 1),
            "image_url": self.image_url,
            "url": self.url,
            "description": self.description,
            "maker": self.maker,
            "jan": self.jan,
            "category": self.category,
        }


def normalize_jan(value: str) -> str:
    return re.sub(r"\D", "", value or "")


def http_text(
    url: str,
    *,
    timeout: float = 16,
    encoding: str = "utf-8",
    extra_headers: dict[str, str] | None = None,
) -> str:
    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "text/html,application/xhtml+xml",
        "Accept-Language": "ja,en-US;q=0.8,en;q=0.6",
        "Accept-Encoding": "identity",
        "Connection": "close",
    }
    if extra_headers:
        headers.update(extra_headers)
    req = Request(
        url,
        headers=headers,
    )
    with urlopen(req, timeout=timeout, context=HTTP_CONTEXT) as resp:
        raw = resp.read()
        charset = resp.headers.get_content_charset()
    if not charset:
        head = raw[:4096].decode("ascii", errors="ignore")
        match = re.search(r'charset=["\']?([A-Za-z0-9._-]+)', head, re.I)
        if match:
            charset = match.group(1)
    return raw.decode(charset or encoding, errors="replace")


def score_candidate(candidate: Candidate, target_jan: str) -> float:
    score = 30.0
    if candidate.jan and candidate.jan == target_jan:
        score += 34
    if candidate.name:
        score += 10
    if candidate.image_url:
        score += 14
    if candidate.description:
        score += 6
    if candidate.category:
        score += 4
    if candidate.maker:
        score += 3
    if (
        "Yahoo" in candidate.source
        or "Rakuten" in candidate.source
        or "楽天" in candidate.source
        or "Amazon" in candidate.source
        or "ヨドバシ" in candidate.source
    ):
        score += 4
    return min(score, 98.0)


def clean_html_text(value: str) -> str:
    text = re.sub(r"<[^>]+>", " ", value or "")
    text = html_lib.unescape(text)
    return re.sub(r"\s+", " ", text).strip()


def absolute_web_url(value: str, base_url: str) -> str:
    if not value:
        return ""
    if value.startswith("//"):
        return f"https:{value}"
    return urljoin(base_url, value)


def product_name_search_query(name: str) -> str:
    query = re.sub(r"【[^】]+】", " ", name or "")
    query = re.sub(r"\[[^\]]*(?:新品|中古|保証|未開封|送料無料)[^\]]*\]", " ", query)
    query = re.sub(r"\s+", " ", query).strip()
    return query[:80]


def response_text(response: Any) -> str:
    content = getattr(response, "content", response)
    if isinstance(content, list):
        parts = []
        for item in content:
            if isinstance(item, dict):
                parts.append(str(item.get("text") or item.get("content") or ""))
            else:
                parts.append(str(item))
        return "\n".join(part for part in parts if part)
    return str(content or "")


def parse_json_response(text: str) -> dict[str, Any]:
    cleaned = text.strip()
    if cleaned.startswith("```"):
        cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned)
        cleaned = re.sub(r"\s*```$", "", cleaned)
    try:
        value = json.loads(cleaned)
    except json.JSONDecodeError:
        match = re.search(r"\{.*\}", cleaned, re.S)
        if not match:
            raise
        value = json.loads(match.group(0))
    if not isinstance(value, dict):
        raise ValueError("GenAI response was not a JSON object")
    return value


def build_genai_prompt(
    jan: str,
    candidates: list[Candidate],
    web_evidence: list[dict[str, str]],
) -> str:
    candidate_payload = []
    for candidate in candidates[:5]:
        item = candidate.as_dict()
        item.pop("image_url", None)
        candidate_payload.append(item)
    payload = {
        "jan_code": jan,
        "candidate_products": candidate_payload,
        "evidence_urls": web_evidence[:5],
        "allowed_category_options": CATEGORY_OPTIONS,
    }
    return f"""
あなたは商品マスタ補完のためのAIアシスタントです。
以下の公開EC検索結果だけを根拠に、商品マスタへ登録するための候補を整理してください。

重要な制約:
- 与えられた candidate_products と evidence_urls に含まれる情報だけを使ってください。
- 仕様は商品名・説明・カテゴリ・根拠URLから読み取れる事実だけにしてください。
- 不明なメーカー、型番、仕様は推測せず、空文字または空オブジェクトにしてください。
- 画像URLは生成しないでください。画像は別工程で取得済みの候補だけを使います。
- description_candidate は実務担当者がレビューしやすい日本語の短い説明文にしてください。
- category_candidates は allowed_category_options から最大3件を選び、confidence は0.0から1.0で返してください。
- 出力はJSONオブジェクトのみ。Markdownや説明文は付けないでください。

返却JSONスキーマ:
{{
  "identified_product": "商品名候補",
  "maker": "メーカー候補",
  "model_number": "型番候補",
  "jan_code": "{jan}",
  "confidence": 0.0,
  "reason": "商品特定の根拠を1文で",
  "description_candidate": "説明文候補",
  "specifications": {{
    "仕様名": "仕様値"
  }},
  "category_candidates": [
    {{
      "category": "allowed_category_options内のカテゴリ",
      "confidence": 0.0,
      "reason": "カテゴリ候補の根拠"
    }}
  ],
  "evidence": [
    {{
      "source": "根拠元",
      "url": "根拠URL"
    }}
  ]
}}

入力データ:
{json.dumps(payload, ensure_ascii=False, indent=2)}
""".strip()


def build_compact_genai_prompt(
    jan: str,
    candidates: list[Candidate],
    web_evidence: list[dict[str, str]],
) -> str:
    top_candidates = []
    for candidate in candidates[:5]:
        top_candidates.append(
            {
                "name": candidate.name,
                "source": candidate.source,
                "description": candidate.description,
                "jan": candidate.jan,
                "category": candidate.category,
            }
        )
    payload = {
        "jan_code": jan,
        "candidate_products": top_candidates,
        "evidence_urls": web_evidence[:5],
        "allowed_category_options": CATEGORY_OPTIONS,
    }
    return f"""
商品マスタ補完候補を、必ず有効なJSONだけで返してください。コードブロックは禁止です。
根拠は入力データのみ。不明な項目は空文字または空オブジェクトにしてください。
各説明・理由は80文字以内、仕様は最大6項目、カテゴリは最大3件にしてください。

JSONスキーマ:
{{
  "identified_product": "",
  "maker": "",
  "model_number": "",
  "jan_code": "{jan}",
  "confidence": 0.0,
  "reason": "",
  "description_candidate": "",
  "specifications": {{}},
  "category_candidates": [
    {{"category": "", "confidence": 0.0, "reason": ""}}
  ],
  "evidence": [
    {{"source": "", "url": ""}}
  ]
}}

入力:
{json.dumps(payload, ensure_ascii=False, indent=2)}
""".strip()


def empty_ai_result(message: str, status: str = "skipped") -> dict[str, Any]:
    return {
        "status": status,
        "model": CHAT_MODEL_ID,
        "message": message,
    }


def normalize_ai_result(result: dict[str, Any], jan: str, web_evidence: list[dict[str, str]]) -> dict[str, Any]:
    confidence = result.get("confidence") if isinstance(result.get("confidence"), (int, float)) else 0
    if confidence > 1:
        confidence = confidence / 100
    confidence = max(0, min(float(confidence), 1))
    normalized = {
        "identified_product": str(result.get("identified_product") or ""),
        "maker": str(result.get("maker") or ""),
        "model_number": str(result.get("model_number") or ""),
        "jan_code": str(result.get("jan_code") or jan),
        "confidence": confidence,
        "reason": str(result.get("reason") or ""),
        "description_candidate": str(result.get("description_candidate") or ""),
        "specifications": result.get("specifications") if isinstance(result.get("specifications"), dict) else {},
        "category_candidates": result.get("category_candidates")
        if isinstance(result.get("category_candidates"), list)
        else [],
        "evidence": result.get("evidence") if isinstance(result.get("evidence"), list) else [],
    }
    if not normalized["evidence"]:
        normalized["evidence"] = [
            {"source": item.get("source", ""), "url": item.get("url", "")}
            for item in web_evidence[:3]
            if item.get("url")
        ]
    for item in normalized["category_candidates"]:
        if isinstance(item, dict) and isinstance(item.get("confidence"), (int, float)) and item["confidence"] > 1:
            item["confidence"] = item["confidence"] / 100
    return normalized


def generate_ai_enrichment(
    jan: str,
    candidates: list[Candidate],
    web_evidence: list[dict[str, str]],
) -> dict[str, Any]:
    if not GENAI_ENABLED:
        return empty_ai_result("PRODUCT_SEARCH_GENAI=0 のためGenAI補完をスキップしました。")
    if not COMPARTMENT_ID:
        return empty_ai_result("OCI_COMPARTMENT_ID が未設定のためGenAI補完をスキップしました。", status="error")
    if not candidates:
        return empty_ai_result("商品候補が取得できなかったためGenAI補完をスキップしました。")
    if ChatOCIGenAI is None or HumanMessage is None:
        return empty_ai_result("langchain_oci または langchain_core が利用できません。", status="error")

    prompt = build_genai_prompt(jan, candidates, web_evidence)
    try:
        llm = ChatOCIGenAI(
            model_id=CHAT_MODEL_ID,
            service_endpoint=ENDPOINT_CHAT,
            compartment_id=COMPARTMENT_ID,
            model_kwargs={"temperature": 0, "max_tokens": GENAI_MAX_TOKENS},
            **OCI_CHAT_AUTH,
        )
        text = response_text(llm.invoke([HumanMessage(content=prompt)]))
        try:
            result = parse_json_response(text)
        except Exception as first_exc:
            retry_prompt = build_compact_genai_prompt(jan, candidates, web_evidence)
            retry_text = response_text(llm.invoke([HumanMessage(content=retry_prompt)]))
            try:
                result = parse_json_response(retry_text)
            except Exception as retry_exc:
                raise ValueError(f"GenAI JSON解析失敗: {retry_exc}; 初回エラー: {first_exc}") from retry_exc
        return {
            "status": "ok",
            "model": CHAT_MODEL_ID,
            "result": normalize_ai_result(result, jan, web_evidence),
        }
    except Exception as exc:
        return {
            "status": "error",
            "model": CHAT_MODEL_ID,
            "error": str(exc),
        }


def lookup_rakuten_public(jan: str) -> tuple[list[Candidate], SourceStatus]:
    source = "楽天公開検索ページ"
    url = f"https://search.rakuten.co.jp/search/mall/{quote(jan)}/"
    try:
        html_text = http_text(url)
    except (HTTPError, URLError, TimeoutError) as exc:
        return [], SourceStatus(source, "bad", f"取得失敗: {exc}")

    match = re.search(r'"structuredDataCarousel":"((?:\\.|[^"\\])*)"', html_text)
    if not match:
        return [], SourceStatus(source, "warn", "構造化商品データなし")

    try:
        decoded = json.loads(f'"{match.group(1)}"')
        carousel = json.loads(decoded)
    except json.JSONDecodeError as exc:
        return [], SourceStatus(source, "bad", f"構造化データ解析失敗: {exc}")

    candidates: list[Candidate] = []
    for element in carousel.get("itemListElement") or []:
        item = element.get("item") if isinstance(element, dict) else None
        if not isinstance(item, dict):
            continue
        name = html_lib.unescape(item.get("name") or "")
        images = item.get("image") or []
        if isinstance(images, str):
            images = [images]
        offers = item.get("offers") or {}
        rating = item.get("aggregateRating") or {}
        price = offers.get("price") if isinstance(offers, dict) else None
        review_count = rating.get("reviewCount") if isinstance(rating, dict) else None
        rating_value = rating.get("ratingValue") if isinstance(rating, dict) else None
        url = item.get("url") or ""
        raw_text = json.dumps(item, ensure_ascii=False)
        exact_match = jan in raw_text
        description_parts = []
        if price:
            description_parts.append(f"楽天掲載価格: {price}円")
        if rating_value:
            description_parts.append(f"評価: {rating_value}")
        if review_count:
            description_parts.append(f"レビュー: {review_count}件")
        if exact_match:
            description_parts.append("JAN/variantId一致を確認")
        candidate = Candidate(
            name=name,
            source=source,
            confidence=0,
            image_url=images[0] if images else "",
            url=url,
            description=" / ".join(description_parts),
            maker="Apple" if re.search(r"\bApple\b|アップル", name, re.I) else "",
            jan=jan if exact_match else "",
            category="楽天市場 > 検索結果",
            raw=item,
        )
        candidate.confidence = score_candidate(candidate, jan) + (16 if exact_match else 0)
        candidate.confidence = min(candidate.confidence, 94.0)
        candidates.append(candidate)

    candidates.sort(key=lambda item: item.confidence, reverse=True)
    level = "ok" if candidates else "warn"
    return candidates, SourceStatus(source, level, f"{len(candidates)}件取得")


def lookup_yahoo_public(jan: str) -> tuple[list[Candidate], SourceStatus]:
    source = "Yahoo!ショッピング公開検索ページ"
    url = f"https://shopping.yahoo.co.jp/search/{quote(jan)}/0/"
    try:
        html_text = http_text(url)
    except (HTTPError, URLError, TimeoutError) as exc:
        return [], SourceStatus(source, "bad", f"取得失敗: {exc}")

    image_urls = []
    for match in re.finditer(r'<link[^>]+rel="preload"[^>]+as="image"[^>]+href="([^"]+)"', html_text):
        image_url = html_lib.unescape(match.group(1))
        if "item-shopping.c.yimg.jp" in image_url and image_url not in image_urls:
            image_urls.append(image_url)
    candidates = [
        Candidate(
            name=f"Yahoo!ショッピング検索候補 JAN {jan}",
            source=source,
            confidence=48,
            image_url=image_url,
            url=url,
            description="公開検索ページの画像プリロード情報から抽出",
            jan=jan,
            category="Yahoo!ショッピング > 検索結果",
        )
        for image_url in image_urls[:8]
    ]
    level = "ok" if candidates else "warn"
    return candidates, SourceStatus(source, level, f"{len(candidates)}件取得")


def lookup_amazon_public(query: str, target_jan: str, query_kind: str) -> tuple[list[Candidate], SourceStatus]:
    source = f"Amazon.co.jp公開検索ページ（{query_kind}）"
    if lxml_html is None:
        return [], SourceStatus(source, "bad", "lxml が利用できないため解析できません")

    url = f"https://www.amazon.co.jp/s?k={quote(query)}"
    try:
        html_text = http_text(
            url,
            timeout=AMAZON_TIMEOUT,
            extra_headers={
                "User-Agent": (
                    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125 Safari/537.36"
                ),
                "Accept-Language": "ja-JP,ja;q=0.9,en-US;q=0.7,en;q=0.5",
            },
        )
    except (HTTPError, URLError, TimeoutError, OSError) as exc:
        return [], SourceStatus(source, "bad", f"取得失敗: {exc}")

    lower_html = html_text.lower()
    if "captcha" in lower_html or "robot check" in lower_html:
        return [], SourceStatus(source, "bad", "CAPTCHA/Robot Checkのため取得不可")

    try:
        doc = lxml_html.fromstring(html_text)
    except Exception as exc:
        return [], SourceStatus(source, "bad", f"HTML解析失敗: {exc}")

    cards = doc.xpath('//div[@data-component-type="s-search-result" and @data-asin]')
    candidates: list[Candidate] = []
    seen_asins: set[str] = set()
    for card in cards[:12]:
        asin = (card.get("data-asin") or "").strip()
        if not asin or asin in seen_asins:
            continue
        seen_asins.add(asin)

        titles = card.xpath('.//h2//span/text() | .//span[contains(@class,"a-text-normal")]/text()')
        name = clean_html_text(" ".join(text.strip() for text in titles if text.strip()))
        if not name:
            continue

        product_url = f"https://www.amazon.co.jp/dp/{asin}"
        image_urls = card.xpath('.//img[contains(@class,"s-image")]/@src')
        card_text = clean_html_text(lxml_html.tostring(card, encoding="unicode"))
        if "スポンサー" in card_text or "Sponsored" in card_text:
            continue
        prices = card.xpath('.//span[contains(@class,"a-price")]//span[contains(@class,"a-offscreen")]/text()')
        ratings = card.xpath('.//span[contains(@class,"a-icon-alt")]/text()')
        reviews = card.xpath('.//span[contains(@class,"a-size-base") and contains(@class,"s-underline-text")]/text()')
        exact_match = target_jan in card_text

        description_parts = []
        if prices:
            description_parts.append(f"Amazon掲載価格: {clean_html_text(prices[0])}")
        if ratings:
            description_parts.append(f"評価: {clean_html_text(ratings[0])}")
        if reviews:
            review_text = clean_html_text(reviews[0])
            if review_text:
                description_parts.append(f"レビュー: {review_text}")
        if exact_match:
            description_parts.append("JAN一致を確認")
        elif query_kind == "JAN検索":
            description_parts.append("JAN検索結果から候補抽出")
        else:
            description_parts.append("商品名検索で候補抽出")

        candidate = Candidate(
            name=name,
            source=source,
            confidence=0,
            image_url=image_urls[0] if image_urls else "",
            url=product_url,
            description=" / ".join(description_parts),
            maker="",
            jan=target_jan if exact_match else "",
            category="Amazon.co.jp > 検索結果",
            raw={"search_url": url, "query": query, "query_kind": query_kind, "asin": asin},
        )
        candidate.confidence = score_candidate(candidate, target_jan)
        if query_kind == "JAN検索" and not candidate.jan:
            candidate.confidence = min(candidate.confidence + 8, 82.0)
        elif query_kind == "商品名検索" and not candidate.jan:
            candidate.confidence = min(candidate.confidence, 76.0)
        candidates.append(candidate)

    candidates.sort(key=lambda item: item.confidence, reverse=True)
    level = "ok" if candidates else "warn"
    return candidates[:8], SourceStatus(source, level, f"{len(candidates[:8])}件取得")


def lookup_yodobashi_public(query: str, target_jan: str, query_kind: str) -> tuple[list[Candidate], SourceStatus]:
    source = f"ヨドバシ公開検索ページ（{query_kind}）"
    url = f"https://www.yodobashi.com/?word={quote(query)}"
    try:
        html_text = http_text(url, timeout=12)
    except (HTTPError, URLError, TimeoutError) as exc:
        return [], SourceStatus(source, "bad", f"取得失敗: {exc}")

    if "の検索に一致する商品は見つかりませんでした" in html_text:
        return [], SourceStatus(source, "warn", "0件取得")

    list_start = html_text.find("srcResultItem spt_hznList")
    if list_start == -1:
        list_start = html_text.find("searchResultsHead")
    scoped_html = html_text[list_start:] if list_start != -1 else html_text

    candidates: list[Candidate] = []
    for match in re.finditer(r"<!-- pListBlock -->(.*?)<!-- /pListBlock -->", scoped_html, re.S):
        block = match.group(1)
        link_match = re.search(r'<a[^>]+class="[^"]*\bcImg\b[^"]*"[^>]+href="([^"]+)"', block)
        if not link_match:
            link_match = re.search(r'<a[^>]+href="([^"]+)"[^>]*>\s*<div class="pImg', block)
        image_match = re.search(r'<img[^>]+src="([^"]+)"', block)
        name_match = re.search(r'<div class="pName[^"]*">(.*?)</div>\s*</a>', block, re.S)
        if not link_match or not name_match:
            continue

        p_parts = re.findall(r"<p[^>]*>(.*?)</p>", name_match.group(1), re.S)
        maker = clean_html_text(p_parts[0]) if p_parts else ""
        product_name = clean_html_text(p_parts[-1]) if p_parts else clean_html_text(name_match.group(1))
        name = product_name if not maker or maker in product_name else f"{maker} {product_name}"
        if not name:
            continue

        category_matches = re.findall(r'<li><a[^>]*>(.*?)</a></li>', block, re.S)
        category = clean_html_text(category_matches[-1]) if category_matches else "ヨドバシ.com > 検索結果"
        price_match = re.search(r'<span class="productPrice">(.*?)</span>', block, re.S)
        stock_match = re.search(r'<span class="(?:green|gray|red)">(.*?)</span>', block, re.S)
        description_parts = []
        if price_match:
            description_parts.append(f"ヨドバシ掲載価格: {clean_html_text(price_match.group(1))}")
        if stock_match:
            description_parts.append(clean_html_text(stock_match.group(1)))
        if query_kind == "JAN検索" and target_jan in block:
            description_parts.append("JAN一致を確認")
        elif query_kind == "商品名検索":
            description_parts.append("商品名検索で候補抽出")

        candidate = Candidate(
            name=name,
            source=source,
            confidence=0,
            image_url=absolute_web_url(image_match.group(1), url) if image_match else "",
            url=absolute_web_url(link_match.group(1), "https://www.yodobashi.com/"),
            description=" / ".join(description_parts),
            maker=maker,
            jan=target_jan if target_jan in block else "",
            category=f"ヨドバシ.com > {category}" if category else "ヨドバシ.com > 検索結果",
            raw={"search_url": url, "query": query, "query_kind": query_kind},
        )
        candidate.confidence = score_candidate(candidate, target_jan)
        if query_kind == "商品名検索" and not candidate.jan:
            candidate.confidence = min(candidate.confidence, 76.0)
        candidates.append(candidate)

    candidates.sort(key=lambda item: item.confidence, reverse=True)
    level = "ok" if candidates else "warn"
    return candidates[:8], SourceStatus(source, level, f"{len(candidates[:8])}件取得")


def candidate_from_dict(item: dict[str, Any]) -> Candidate:
    try:
        confidence = float(item.get("confidence") or 0)
    except (TypeError, ValueError):
        confidence = 0
    return Candidate(
        name=str(item.get("name") or ""),
        source=str(item.get("source") or ""),
        confidence=confidence,
        image_url=str(item.get("image_url") or ""),
        url=str(item.get("url") or ""),
        description=str(item.get("description") or ""),
        maker=str(item.get("maker") or ""),
        jan=str(item.get("jan") or ""),
        category=str(item.get("category") or ""),
    )


def evidence_from_dict(item: dict[str, Any]) -> dict[str, str]:
    return {
        "source": str(item.get("source") or ""),
        "title": str(item.get("title") or ""),
        "url": str(item.get("url") or ""),
        "snippet": str(item.get("snippet") or ""),
    }


def product_patch_from_ai(product: dict[str, Any], ai_enrichment: dict[str, Any]) -> dict[str, str]:
    if ai_enrichment.get("status") != "ok":
        return {}
    ai_result = ai_enrichment.get("result") or {}
    patch: dict[str, str] = {}
    description = ai_result.get("description_candidate")
    if description:
        patch["description"] = str(description)
    maker = ai_result.get("maker")
    if maker and not product.get("maker"):
        patch["maker"] = str(maker)
    top_categories = ai_result.get("category_candidates") or []
    if top_categories and isinstance(top_categories[0], dict):
        category = top_categories[0].get("category")
        current_category = str(product.get("category") or "")
        if category and (not current_category or "検索結果" in current_category):
            patch["category"] = str(category)
    return patch


def search_product(jan: str) -> dict[str, Any]:
    normalized = normalize_jan(jan)
    statuses: list[SourceStatus] = []
    candidates: list[Candidate] = []
    web_evidence: list[dict[str, str]] = []

    if len(normalized) not in (8, 13):
        statuses.append(SourceStatus("入力チェック", "warn", "JANは通常8桁または13桁です"))
    else:
        statuses.append(SourceStatus("入力チェック", "ok", "JAN形式OK"))

    rakuten_public_candidates, rakuten_public_status = lookup_rakuten_public(normalized)
    candidates.extend(rakuten_public_candidates)
    statuses.append(rakuten_public_status)
    if rakuten_public_candidates:
        web_evidence.append(
            {
                "source": "楽天公開検索ページ",
                "title": f"楽天市場 {normalized} 検索結果",
                "url": f"https://search.rakuten.co.jp/search/mall/{quote(normalized)}/",
                "snippet": f"{len(rakuten_public_candidates)}件の商品候補を構造化データから抽出",
            }
        )

    yahoo_public_candidates, yahoo_public_status = lookup_yahoo_public(normalized)
    candidates.extend(yahoo_public_candidates)
    statuses.append(yahoo_public_status)
    if yahoo_public_candidates:
        web_evidence.append(
            {
                "source": "Yahoo!ショッピング公開検索ページ",
                "title": f"Yahoo!ショッピング {normalized} 検索結果",
                "url": f"https://shopping.yahoo.co.jp/search/{quote(normalized)}/0/",
                "snippet": f"{len(yahoo_public_candidates)}件の画像候補を公開検索ページから抽出",
            }
        )

    if AMAZON_ENABLED:
        amazon_candidates, amazon_status = lookup_amazon_public(normalized, normalized, "JAN検索")
        if not amazon_candidates and amazon_status.level != "bad" and candidates:
            fallback_query = product_name_search_query(candidates[0].name)
            if fallback_query and fallback_query != normalized:
                fallback_candidates, fallback_status = lookup_amazon_public(fallback_query, normalized, "商品名検索")
                if fallback_candidates:
                    amazon_candidates = fallback_candidates
                    amazon_status = fallback_status
                else:
                    amazon_status.message = f"{amazon_status.message} / 商品名検索も0件"
        candidates.extend(amazon_candidates)
        statuses.append(amazon_status)
        if amazon_candidates:
            search_url = amazon_candidates[0].raw.get("search_url") or f"https://www.amazon.co.jp/s?k={quote(normalized)}"
            web_evidence.append(
                {
                    "source": amazon_candidates[0].source,
                    "title": f"Amazon.co.jp {normalized} 関連検索結果",
                    "url": search_url,
                    "snippet": f"{len(amazon_candidates)}件の商品候補を公開検索ページから抽出",
                }
            )

    if YODOBASHI_ENABLED:
        yodobashi_candidates, yodobashi_status = lookup_yodobashi_public(normalized, normalized, "JAN検索")
        if not yodobashi_candidates and candidates:
            fallback_query = product_name_search_query(candidates[0].name)
            if fallback_query and fallback_query != normalized:
                fallback_candidates, fallback_status = lookup_yodobashi_public(fallback_query, normalized, "商品名検索")
                if fallback_candidates:
                    yodobashi_candidates = fallback_candidates
                    yodobashi_status = fallback_status
                else:
                    yodobashi_status.message = f"{yodobashi_status.message} / 商品名検索も0件"
        candidates.extend(yodobashi_candidates)
        statuses.append(yodobashi_status)
        if yodobashi_candidates:
            search_url = yodobashi_candidates[0].raw.get("search_url") or f"https://www.yodobashi.com/?word={quote(normalized)}"
            web_evidence.append(
                {
                    "source": yodobashi_candidates[0].source,
                    "title": f"ヨドバシ.com {normalized} 関連検索結果",
                    "url": search_url,
                    "snippet": f"{len(yodobashi_candidates)}件の商品候補を公開検索ページから抽出",
                }
            )

    candidates.sort(key=lambda item: item.confidence, reverse=True)
    if candidates:
        product = candidates[0].as_dict()
    else:
        product = {
            "name": "",
            "source": "検索結果なし",
            "confidence": 0,
            "image_url": "",
            "url": "",
            "description": "",
            "maker": "",
            "jan": normalized,
            "category": "",
        }
        statuses.append(SourceStatus("検索結果", "warn", "実検索で商品候補・画像候補を取得できませんでした"))

    return {
        "jan": normalized,
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "genai_used": False,
        "search_plan": [
            "JANを正規化し、8桁/13桁を確認",
            "楽天/Yahoo/Amazon公開検索ページから候補を抽出",
            "画像・商品名・カテゴリ・根拠URLを先にレビュー候補として提示",
            "取得候補をOCI Generative AIへ渡し、説明・仕様・カテゴリ候補を後追い生成",
        ],
        "product": product,
        "candidates": [item.as_dict() for item in candidates[:20]],
        "web_evidence": web_evidence[:20],
        "source_status": [status.__dict__ for status in statuses],
    }


def enrich_product(jan: str) -> dict[str, Any]:
    payload = search_product(jan)
    candidates = [candidate_from_dict(item) for item in payload["candidates"]]
    ai_enrichment = generate_ai_enrichment(payload["jan"], candidates, payload["web_evidence"])
    product_patch = product_patch_from_ai(payload["product"], ai_enrichment)
    payload["product"].update(product_patch)
    payload["ai_enrichment"] = ai_enrichment
    payload["genai_used"] = ai_enrichment.get("status") == "ok"
    if ai_enrichment.get("status") == "ok":
        status = SourceStatus("OCI Generative AI", "ok", f"{CHAT_MODEL_ID}で補完候補を生成")
    elif ai_enrichment.get("status") == "error":
        status = SourceStatus("OCI Generative AI", "bad", ai_enrichment.get("error", "補完失敗"))
    else:
        status = SourceStatus("OCI Generative AI", "warn", ai_enrichment.get("message", "補完スキップ"))
    payload["source_status"].append(status.__dict__)
    return payload


# ---- Supplier data mapping demo ----

try:
    import oracledb
except Exception:
    oracledb = None

try:
    import openpyxl
except Exception:
    openpyxl = None


ROOT_DIR = Path(__file__).resolve().parent
DEFAULT_PORT = int(os.getenv("PRODUCT_MAPPING_DEMO_PORT", "5011"))
FIELD_TABLE = os.getenv("PRODUCT_MAPPING_FIELD_TABLE", "product_master_field_dict")
MAX_PREVIEW_ROWS = 6
FIELD_CACHE_SECONDS = 300

# Keep the mapping demo self-contained: it connects to ADB directly instead of
# importing app.py (which also owns unrelated Flask and GenAI configuration).
ADB_WALLET_DIR = Path(os.path.expanduser(os.getenv(
    "PRODUCT_MAPPING_ADB_WALLET_DIR",
    str(ROOT_DIR / "Wallet_SEZ0VDU90UAGHSE2"),
)))
ADB_CONFIG = {
    "user": os.getenv("PRODUCT_MAPPING_ADB_USER", ""),
    "password": os.getenv("PRODUCT_MAPPING_ADB_PASSWORD", ""),
    "dsn": os.getenv("PRODUCT_MAPPING_ADB_DSN", ""),
    "config_dir": str(ADB_WALLET_DIR),
    "wallet_location": str(ADB_WALLET_DIR),
    "wallet_password": os.getenv("PRODUCT_MAPPING_ADB_WALLET_PASSWORD", ""),
}
ADB_SESSION_DEPT = os.getenv("PRODUCT_MAPPING_ADB_DEPT", "").strip()
ADB_POOL: Any | None = None


def init_adb_pool() -> None:
    """Create the small ADB pool used by the supplier mapping dictionary."""
    global ADB_POOL
    if ADB_POOL is not None or oracledb is None:
        return
    try:
        ADB_POOL = oracledb.create_pool(min=1, max=6, increment=1, **ADB_CONFIG)
    except Exception:
        # get_db() makes a direct connection and surfaces the original error when
        # the pool cannot be created (for example while the wallet is absent).
        ADB_POOL = None


def get_db() -> Any:
    """Return an ADB connection without relying on app.py."""
    if oracledb is None:
        raise RuntimeError("python-oracledb is not installed")
    missing = [name for name in ("user", "password", "dsn", "wallet_password") if not ADB_CONFIG[name]]
    if missing:
        raise RuntimeError(f"ADB configuration is missing: {', '.join(missing)}")
    if not ADB_WALLET_DIR.is_dir():
        raise RuntimeError(f"ADB wallet directory was not found: {ADB_WALLET_DIR}")

    init_adb_pool()
    conn = ADB_POOL.acquire() if ADB_POOL is not None else oracledb.connect(**ADB_CONFIG)
    try:
        if ADB_SESSION_DEPT:
            cursor = conn.cursor()
            cursor.execute(
                """
                BEGIN
                  select_ai_user.pkg_emp_ctx.set_dept(:dept);
                END;
                """,
                {"dept": ADB_SESSION_DEPT},
            )
            cursor.close()
        return conn
    except Exception:
        conn.close()
        raise


ENDPOINT_CHAT_DEFAULT = ENDPOINT_CHAT or "https://inference.generativeai.us-chicago-1.oci.oraclecloud.com"
ENDPOINT_CHAT_OSAKA = os.getenv("OCI_GENAI_OSAKA_ENDPOINT", "https://inference.generativeai.ap-osaka-1.oci.oraclecloud.com")
FIELD_CACHE: dict[str, Any] = {"expires_at": 0.0, "fields": None, "status": None}
FIELD_CACHE_LOCK = threading.Lock()
FIELD_PRELOAD_STATE: dict[str, Any] = {
    "running": False,
    "last_started_at": None,
    "last_finished_at": None,
    "last_error": None,
}
GENAI_JUDGE_ENABLED = os.getenv("PRODUCT_MAPPING_GENAI", "1").strip().lower() not in ("0", "false", "no", "off")
QUALITY_GENAI_ENABLED = os.getenv("PRODUCT_QUALITY_GENAI", "1").strip().lower() not in ("0", "false", "no", "off")
GENAI_JUDGE_MODEL_ID = "google.gemini-2.5-flash-lite"
GENAI_MODEL_OPTIONS = [
    {
        "key": "gemini-flash-lite",
        "label": "Gemini 2.5 Flash-Lite",
        "model_id": "google.gemini-2.5-flash-lite",
        "endpoint": ENDPOINT_CHAT_DEFAULT,
        "default": False,
    },
    {
        "key": "gemini-flash",
        "label": "Gemini 2.5 Flash",
        "model_id": "google.gemini-2.5-flash",
        "endpoint": ENDPOINT_CHAT_DEFAULT,
        "max_output_tokens": 4000,
        "default": False,
    },
    {
        "key": "grok-4-3",
        "label": "Grok 4.3",
        "model_id": "xai.grok-4.3",
        "endpoint": ENDPOINT_CHAT_DEFAULT,
        "default": True,
    },
    {
        "key": "gpt-5-5",
        "label": "GPT 5.5",
        "model_id": "openai.gpt-5.5",
        "endpoint": ENDPOINT_CHAT_OSAKA,
        "max_tokens_param": "max_completion_tokens",
        "supports_temperature": False,
        "default": False,
    },
]
DEFAULT_GENAI_MODEL_KEY = "grok-4-3"
GENAI_MODEL_BY_KEY = {model["key"]: model for model in GENAI_MODEL_OPTIONS}


app = Flask(__name__)


FALLBACK_FIELDS = [
    {
        "field_code": "product_id",
        "display_order": 1,
        "japanese_name": "商品ID",
        "logical_name": "商品を一意に識別するID",
        "data_type": "string",
        "required_flag": "Y",
        "auto_apply_threshold": 0.90,
        "synonyms": ["商品ID", "商品管理番号", "管理番号", "商品コード", "品番", "ID", "item id", "product id"],
        "value_hints": "英数字、管理番号、商品コード",
        "description": "自社商品マスタ上で商品を識別する主キーまたは管理番号。",
    },
    {
        "field_code": "sku",
        "display_order": 2,
        "japanese_name": "SKU",
        "logical_name": "販売SKU・店舗SKU",
        "data_type": "string",
        "required_flag": "N",
        "auto_apply_threshold": 0.88,
        "synonyms": ["SKU", "店舗SKU", "販売SKU", "商品SKU", "seller sku"],
        "value_hints": "英数字、ハイフン、店舗別コード",
        "description": "販売単位や店舗別の商品管理コード。",
    },
    {
        "field_code": "product_name",
        "display_order": 3,
        "japanese_name": "商品名",
        "logical_name": "商品タイトル・品名",
        "data_type": "string",
        "required_flag": "Y",
        "auto_apply_threshold": 0.90,
        "synonyms": ["商品名", "品名", "商品タイトル", "タイトル", "名称", "商品名称", "item name", "product name"],
        "value_hints": "長めの文字列、ブランド名や型番を含むことが多い",
        "description": "ECサイトや帳票に表示する商品名。",
    },
    {
        "field_code": "product_description",
        "display_order": 4,
        "japanese_name": "商品説明",
        "logical_name": "説明文・キャッチコピー",
        "data_type": "text",
        "required_flag": "N",
        "auto_apply_threshold": 0.82,
        "synonyms": ["商品説明", "説明", "説明文", "仕様", "スペック", "キャッチコピー", "コメント", "紹介文", "description", "catch copy"],
        "value_hints": "文章、特徴、用途、訴求文",
        "description": "商品の説明文、特徴、用途、訴求文。",
    },
    {
        "field_code": "jan_code",
        "display_order": 5,
        "japanese_name": "JANコード",
        "logical_name": "JAN・バーコード",
        "data_type": "string",
        "required_flag": "N",
        "auto_apply_threshold": 0.94,
        "synonyms": ["JAN", "JANコード", "バーコード", "GTIN", "EAN", "jan code", "barcode"],
        "value_hints": "8桁または13桁の数字",
        "description": "JAN/GTINなどの商品識別コード。",
    },
    {
        "field_code": "maker",
        "display_order": 6,
        "japanese_name": "メーカー",
        "logical_name": "製造元",
        "data_type": "string",
        "required_flag": "N",
        "auto_apply_threshold": 0.90,
        "synonyms": ["メーカー", "メーカー名", "製造元", "製造会社", "会社名", "maker", "manufacturer"],
        "value_hints": "会社名、製造元名",
        "description": "商品を製造するメーカー名。",
    },
    {
        "field_code": "brand",
        "display_order": 7,
        "japanese_name": "ブランド",
        "logical_name": "ブランド名",
        "data_type": "string",
        "required_flag": "N",
        "auto_apply_threshold": 0.88,
        "synonyms": ["ブランド", "ブランド名", "ブランドメーカー", "商標", "brand"],
        "value_hints": "ブランド名、シリーズ名",
        "description": "販売上のブランド名。メーカーと異なる場合がある。",
    },
    {
        "field_code": "product_category",
        "display_order": 8,
        "japanese_name": "商品カテゴリ",
        "logical_name": "標準商品カテゴリ",
        "data_type": "string",
        "required_flag": "N",
        "auto_apply_threshold": 0.82,
        "synonyms": ["商品カテゴリ", "カテゴリ", "分類", "ジャンル", "ジャンルID", "カテゴリー", "category", "genre"],
        "value_hints": "カテゴリ名、階層、ジャンルID",
        "description": "商品マスタ上の商品分類。ECモールのジャンルや仕入先分類から推定する。",
    },
    {
        "field_code": "maker_category",
        "display_order": 9,
        "japanese_name": "メーカーカテゴリ",
        "logical_name": "メーカー独自分類",
        "data_type": "string",
        "required_flag": "N",
        "auto_apply_threshold": 0.84,
        "synonyms": ["メーカーカテゴリ", "メーカー分類", "メーカー商品分類", "仕入先分類", "メーカー品種"],
        "value_hints": "メーカー独自の分類、部品カテゴリ",
        "description": "メーカーや仕入先が持つ独自の商品分類。",
    },
    {
        "field_code": "price",
        "display_order": 10,
        "japanese_name": "販売価格",
        "logical_name": "売価・販売単価",
        "data_type": "number",
        "required_flag": "N",
        "auto_apply_threshold": 0.88,
        "synonyms": ["販売価格", "売価", "販売単価", "価格", "税込金額", "税込価格", "金額", "price", "selling price"],
        "value_hints": "数値、円、税込/税抜価格",
        "description": "ECサイトで販売する価格。",
    },
    {
        "field_code": "list_price",
        "display_order": 11,
        "japanese_name": "定価",
        "logical_name": "メーカー希望小売価格・表示価格",
        "data_type": "number",
        "required_flag": "N",
        "auto_apply_threshold": 0.86,
        "synonyms": ["定価", "標準価格", "メーカー希望小売価格", "希望小売価格", "表示価格", "参考価格", "list price"],
        "value_hints": "数値、標準価格、参考価格",
        "description": "標準価格、定価、表示価格。",
    },
    {
        "field_code": "cost_price",
        "display_order": 12,
        "japanese_name": "仕入価格",
        "logical_name": "仕入単価・卸単価",
        "data_type": "number",
        "required_flag": "N",
        "auto_apply_threshold": 0.86,
        "synonyms": ["仕入価格", "仕入単価", "卸価格", "卸単価", "原価", "cost", "purchase price"],
        "value_hints": "数値、卸単価、仕入単価",
        "description": "仕入先からの購入単価。",
    },
    {
        "field_code": "tax_type",
        "display_order": 13,
        "japanese_name": "税区分",
        "logical_name": "税込・税抜・軽減税率",
        "data_type": "string",
        "required_flag": "N",
        "auto_apply_threshold": 0.78,
        "synonyms": ["税区分", "税率", "税込区分", "税抜税込", "消費税", "tax"],
        "value_hints": "税込、税抜、10%、8%、軽減税率",
        "description": "価格の税区分。",
    },
    {
        "field_code": "stock_quantity",
        "display_order": 14,
        "japanese_name": "在庫数",
        "logical_name": "在庫数量",
        "data_type": "number",
        "required_flag": "N",
        "auto_apply_threshold": 0.90,
        "synonyms": ["在庫", "在庫数", "在庫数量", "数量", "stock", "inventory", "qty"],
        "value_hints": "整数、個数、在庫",
        "description": "現在販売可能な在庫数量。",
    },
    {
        "field_code": "sales_status",
        "display_order": 15,
        "japanese_name": "販売ステータス",
        "logical_name": "販売可否・公開状態",
        "data_type": "string",
        "required_flag": "N",
        "auto_apply_threshold": 0.84,
        "synonyms": ["販売ステータス", "販売可否", "販売状態", "公開状態", "ステータス", "status"],
        "value_hints": "販売中、停止、廃番、公開、非公開",
        "description": "販売中、停止、廃番などの状態。",
    },
    {
        "field_code": "image_url",
        "display_order": 16,
        "japanese_name": "商品画像URL",
        "logical_name": "メイン画像URL",
        "data_type": "url",
        "required_flag": "N",
        "auto_apply_threshold": 0.90,
        "synonyms": ["商品画像", "商品画像URL", "画像", "画像URL", "メイン画像", "image", "image url"],
        "value_hints": "http URL、jpg、png、webp",
        "description": "商品画像のURL。",
    },
    {
        "field_code": "product_page_url",
        "display_order": 17,
        "japanese_name": "商品ページURL",
        "logical_name": "商品詳細ページURL",
        "data_type": "url",
        "required_flag": "N",
        "auto_apply_threshold": 0.88,
        "synonyms": ["商品URL", "商品ページURL", "URL", "ページURL", "リンク", "product url", "item url"],
        "value_hints": "http URL、商品ページ",
        "description": "商品詳細ページや販売ページのURL。",
    },
    {
        "field_code": "size",
        "display_order": 18,
        "japanese_name": "サイズ",
        "logical_name": "寸法・規格サイズ",
        "data_type": "string",
        "required_flag": "N",
        "auto_apply_threshold": 0.82,
        "synonyms": ["サイズ", "寸法", "規格", "大きさ", "長さ", "幅", "高さ", "size", "dimension"],
        "value_hints": "mm、cm、m、S/M/L、寸法表記",
        "description": "商品のサイズ、寸法、規格。",
    },
    {
        "field_code": "color",
        "display_order": 19,
        "japanese_name": "カラー",
        "logical_name": "色",
        "data_type": "string",
        "required_flag": "N",
        "auto_apply_threshold": 0.86,
        "synonyms": ["カラー", "色", "色名", "color", "colour"],
        "value_hints": "色名、ブラック、ホワイト、ブルーなど",
        "description": "商品の色。",
    },
    {
        "field_code": "release_date",
        "display_order": 20,
        "japanese_name": "発売日",
        "logical_name": "発売年月日・発売年月",
        "data_type": "date",
        "required_flag": "N",
        "auto_apply_threshold": 0.82,
        "synonyms": ["発売日", "発売年月", "発売年月日", "販売開始日", "リリース日", "release date"],
        "value_hints": "日付、YYYY/MM、YYYY-MM-DD",
        "description": "商品の発売日または発売年月。",
    },
]


@dataclass
class SourceTable:
    filename: str
    headers: list[str]
    rows: list[dict[str, str]]
    encoding: str = "utf-8"


def read_lob(value: Any) -> Any:
    if oracledb is not None and isinstance(value, oracledb.LOB):
        return value.read()
    return value


def normalize_text(value: Any) -> str:
    text = str(value or "").strip().lower()
    text = text.replace("　", " ")
    text = re.sub(r"[\s_＿・/／\\\-–—()（）［\]\[\]【】<>＜＞:：,.，。]+", "", text)
    return text


def tokenize(value: Any) -> list[str]:
    text = str(value or "").strip().lower()
    tokens = re.findall(r"[a-z0-9]+|[ぁ-んァ-ヶー一-龠々]+", text)
    return [token for token in tokens if token]


def parse_synonyms(value: Any) -> list[str]:
    raw = read_lob(value)
    if isinstance(raw, list):
        return [str(v) for v in raw]
    try:
        parsed = json.loads(str(raw or "[]"))
        if isinstance(parsed, list):
            return [str(v) for v in parsed]
    except Exception:
        pass
    return [part.strip() for part in str(raw or "").split(",") if part.strip()]


def parse_json_object(text: str) -> Any:
    cleaned = str(text or "").strip()
    fenced = re.search(r"```(?:json)?\s*(.*?)```", cleaned, re.S | re.I)
    if fenced:
        cleaned = fenced.group(1).strip()
    cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned, flags=re.I)
    cleaned = re.sub(r"\s*```$", "", cleaned)
    try:
        return json.loads(cleaned)
    except Exception:
        pass

    match = re.search(r"(\{.*\}|\[.*\])", cleaned, re.S)
    if match:
        return json.loads(match.group(1))
    raise ValueError("JSON object not found in model response")


def extract_llm_text(response: Any) -> str:
    if hasattr(response, "content") and getattr(response, "content"):
        content = getattr(response, "content")
        if isinstance(content, list):
            parts = []
            for item in content:
                if isinstance(item, dict):
                    parts.append(str(item.get("text") or item.get("content") or item))
                else:
                    parts.append(str(getattr(item, "text", item)))
            return "\n".join(parts)
        return str(content)
    if hasattr(response, "message"):
        message = getattr(response, "message")
        if hasattr(message, "content"):
            content = getattr(message, "content")
            if isinstance(content, list):
                return "\n".join(str(getattr(item, "text", item)) for item in content)
            return str(content)
        return str(message)
    return str(response)


def coerce_mapping_judgment_json(llm: Any, raw_text: str, expected_headers: list[str]) -> dict[str, Any]:
    repair_prompt = (
        "次の応答を、商品マスタ取込ヘッダーマッピング判定のJSONだけに整形してください。"
        "説明文やMarkdownは禁止。"
        "assessments配列には、次のsource_headerをすべて含めてください: "
        + json.dumps(expected_headers, ensure_ascii=False)
        + "\n形式: "
        + '{"assessments":[{"source_header":"元ヘッダー","selected_field_code":"field_code","confidence":0.0,"decision":"auto|review|unmapped","reason":"短い根拠"}]}'
        + "\n応答:\n"
        + str(raw_text or "")[:6000]
    )
    response = llm.invoke([HumanMessage(content=repair_prompt)])
    repaired_text = extract_llm_text(response)
    parsed = parse_json_object(repaired_text)
    return normalize_assessment_payload(parsed)


def normalize_assessment_payload(parsed: Any) -> dict[str, Any]:
    if isinstance(parsed, list):
        return {"assessments": parsed}
    if isinstance(parsed, dict) and isinstance(parsed.get("assessments"), list):
        return parsed
    raise ValueError("invalid assessment JSON")


def public_model_options() -> list[dict[str, Any]]:
    return [
        {
            "key": model["key"],
            "label": model["label"],
            "model_id": model["model_id"],
            "default": bool(model.get("default")),
        }
        for model in GENAI_MODEL_OPTIONS
    ]


def resolve_genai_model(selection: str | None = None) -> dict[str, Any]:
    key_or_id = str(selection or "").strip()
    if key_or_id in GENAI_MODEL_BY_KEY:
        return GENAI_MODEL_BY_KEY[key_or_id]
    for model in GENAI_MODEL_OPTIONS:
        if key_or_id == model["model_id"]:
            return model
    return GENAI_MODEL_BY_KEY[DEFAULT_GENAI_MODEL_KEY]


def load_standard_fields() -> tuple[list[dict[str, Any]], dict[str, Any]]:
    now = time.time()
    with FIELD_CACHE_LOCK:
        if FIELD_CACHE["fields"] is not None and now < float(FIELD_CACHE["expires_at"] or 0):
            return FIELD_CACHE["fields"], FIELD_CACHE["status"]

    if get_db is None:
        return FALLBACK_FIELDS, {"source": "local_fallback", "message": "ADB接続関数を読み込めなかったため、ローカル辞書で動作しています。"}

    conn = None
    try:
        conn = get_db()
        cur = conn.cursor()
        cur.execute(
            f"""
            SELECT field_code, display_order, japanese_name, logical_name, data_type,
                   required_flag, auto_apply_threshold, synonyms, value_hints, description
              FROM {FIELD_TABLE}
             ORDER BY display_order
            """
        )
        fields = []
        for row in cur.fetchall():
            fields.append(
                {
                    "field_code": row[0],
                    "display_order": int(row[1] or 0),
                    "japanese_name": row[2],
                    "logical_name": row[3],
                    "data_type": row[4],
                    "required_flag": row[5],
                    "auto_apply_threshold": float(row[6] or 0.9),
                    "synonyms": parse_synonyms(row[7]),
                    "value_hints": row[8],
                    "description": row[9],
                }
            )
        if fields:
            status = {
                "source": "adb",
                "table": FIELD_TABLE,
                "field_count": len(fields),
            }
            with FIELD_CACHE_LOCK:
                FIELD_CACHE.update({"fields": fields, "status": status, "expires_at": time.time() + FIELD_CACHE_SECONDS})
            return fields, status
    except Exception as exc:
        return FALLBACK_FIELDS, {
            "source": "local_fallback",
            "message": f"ADB辞書を読めなかったため、ローカル辞書で動作しています: {exc.__class__.__name__}: {exc}",
        }
    finally:
        if conn is not None:
            conn.close()
    return FALLBACK_FIELDS, {"source": "local_fallback", "message": "ADB辞書が空のため、ローカル辞書で動作しています。"}


def preload_standard_fields(reason: str = "manual") -> dict[str, Any]:
    with FIELD_CACHE_LOCK:
        ready = FIELD_CACHE["fields"] is not None and time.time() < float(FIELD_CACHE["expires_at"] or 0)
        if ready:
            return {"status": "ready", "reason": reason}
        if FIELD_PRELOAD_STATE["running"]:
            return {"status": "running", "reason": reason}
        FIELD_PRELOAD_STATE.update({
            "running": True,
            "last_started_at": time.time(),
            "last_error": None,
        })

    def worker() -> None:
        try:
            load_standard_fields()
        except Exception as exc:
            with FIELD_CACHE_LOCK:
                FIELD_PRELOAD_STATE["last_error"] = f"{exc.__class__.__name__}: {exc}"
        finally:
            with FIELD_CACHE_LOCK:
                FIELD_PRELOAD_STATE.update({
                    "running": False,
                    "last_finished_at": time.time(),
                })

    threading.Thread(target=worker, name="product-field-preload", daemon=True).start()
    return {"status": "started", "reason": reason}


def field_cache_status() -> dict[str, Any]:
    with FIELD_CACHE_LOCK:
        fields = FIELD_CACHE["fields"]
        status = FIELD_CACHE["status"] or {}
        expires_at = float(FIELD_CACHE["expires_at"] or 0)
        preload = dict(FIELD_PRELOAD_STATE)
    return {
        "ready": fields is not None and time.time() < expires_at,
        "field_count": len(fields or []),
        "dictionary": status,
        "expires_in_seconds": max(0, round(expires_at - time.time(), 1)),
        "preload": preload,
    }


def decode_csv_bytes(file_bytes: bytes) -> tuple[str, str]:
    for encoding in ("utf-8-sig", "cp932", "utf-8"):
        try:
            return file_bytes.decode(encoding), encoding
        except UnicodeDecodeError:
            continue
    return file_bytes.decode("utf-8", errors="replace"), "utf-8-replace"


def read_csv_table(file_bytes: bytes, filename: str) -> SourceTable:
    text, encoding = decode_csv_bytes(file_bytes)
    sample = text[:4096]
    try:
        dialect = csv.Sniffer().sniff(sample)
    except Exception:
        dialect = csv.excel
    reader = csv.DictReader(io.StringIO(text), dialect=dialect)
    headers = [str(header or "").strip() for header in (reader.fieldnames or []) if str(header or "").strip()]
    rows = []
    for row in reader:
        clean_row = {header: str(row.get(header) or "").strip() for header in headers}
        if any(clean_row.values()):
            rows.append(clean_row)
        if len(rows) >= 50:
            break
    if not headers:
        raise ValueError("ヘッダー行を読み取れませんでした。")
    return SourceTable(filename=filename, headers=headers, rows=rows, encoding=encoding)


def read_xlsx_table(file_bytes: bytes, filename: str) -> SourceTable:
    if openpyxl is None:
        return read_xlsx_table_stdlib(file_bytes, filename)
    wb = openpyxl.load_workbook(io.BytesIO(file_bytes), data_only=True, read_only=True)
    ws = wb.active
    raw_rows = list(ws.iter_rows(values_only=True, max_row=51))
    if not raw_rows:
        raise ValueError("Excelシートが空です。")
    headers = [str(value or "").strip() for value in raw_rows[0] if str(value or "").strip()]
    rows = []
    for raw in raw_rows[1:]:
        item = {}
        for idx, header in enumerate(headers):
            item[header] = "" if idx >= len(raw) or raw[idx] is None else str(raw[idx]).strip()
        if any(item.values()):
            rows.append(item)
    if not headers:
        raise ValueError("ヘッダー行を読み取れませんでした。")
    return SourceTable(filename=filename, headers=headers, rows=rows, encoding="xlsx")


def read_xlsx_table_stdlib(file_bytes: bytes, filename: str) -> SourceTable:
    ns = {
        "main": "http://schemas.openxmlformats.org/spreadsheetml/2006/main",
        "rel": "http://schemas.openxmlformats.org/package/2006/relationships",
        "office_rel": "http://schemas.openxmlformats.org/officeDocument/2006/relationships",
    }

    def read_xml(zf: zipfile.ZipFile, path: str) -> ET.Element:
        return ET.fromstring(zf.read(path))

    def col_index(cell_ref: str) -> int:
        letters = re.sub(r"[^A-Z]", "", str(cell_ref or "").upper())
        idx = 0
        for ch in letters:
            idx = idx * 26 + (ord(ch) - ord("A") + 1)
        return max(0, idx - 1)

    with zipfile.ZipFile(io.BytesIO(file_bytes)) as zf:
        shared_strings: list[str] = []
        if "xl/sharedStrings.xml" in zf.namelist():
            root = read_xml(zf, "xl/sharedStrings.xml")
            for item in root.findall("main:si", ns):
                texts = [node.text or "" for node in item.findall(".//main:t", ns)]
                shared_strings.append("".join(texts))

        workbook = read_xml(zf, "xl/workbook.xml")
        first_sheet = workbook.find("main:sheets/main:sheet", ns)
        if first_sheet is None:
            raise ValueError("Excelシートが見つかりません。")
        rel_id = first_sheet.attrib.get(f"{{{ns['office_rel']}}}id")
        rels = read_xml(zf, "xl/_rels/workbook.xml.rels")
        sheet_target = None
        for rel in rels.findall("rel:Relationship", ns):
            if rel.attrib.get("Id") == rel_id:
                sheet_target = rel.attrib.get("Target")
                break
        if not sheet_target:
            raise ValueError("Excelシートの参照を読み取れません。")
        sheet_path = "xl/" + sheet_target.lstrip("/")
        sheet_root = read_xml(zf, sheet_path)

        raw_rows: list[list[str]] = []
        for row in sheet_root.findall(".//main:sheetData/main:row", ns):
            values: list[str] = []
            for cell in row.findall("main:c", ns):
                idx = col_index(cell.attrib.get("r", ""))
                while len(values) <= idx:
                    values.append("")
                value_node = cell.find("main:v", ns)
                inline_node = cell.find("main:is/main:t", ns)
                raw_value = ""
                if inline_node is not None:
                    raw_value = inline_node.text or ""
                elif value_node is not None:
                    raw_value = value_node.text or ""
                    if cell.attrib.get("t") == "s":
                        try:
                            raw_value = shared_strings[int(raw_value)]
                        except Exception:
                            pass
                values[idx] = str(raw_value).strip()
            if any(values):
                raw_rows.append(values)
            if len(raw_rows) >= 51:
                break

    if not raw_rows:
        raise ValueError("Excelシートが空です。")
    headers = [str(value or "").strip() for value in raw_rows[0] if str(value or "").strip()]
    rows = []
    for raw in raw_rows[1:]:
        item = {}
        for idx, header in enumerate(headers):
            item[header] = "" if idx >= len(raw) else str(raw[idx] or "").strip()
        if any(item.values()):
            rows.append(item)
    if not headers:
        raise ValueError("ヘッダー行を読み取れませんでした。")
    return SourceTable(filename=filename, headers=headers, rows=rows, encoding="xlsx")


def read_table_from_upload(file_bytes: bytes, filename: str) -> SourceTable:
    suffix = Path(filename).suffix.lower()
    if suffix in (".xlsx", ".xlsm"):
        return read_xlsx_table(file_bytes, filename)
    return read_csv_table(file_bytes, filename)


def source_table_from_sample(name: str) -> SourceTable:
    samples = {
        "ec": ROOT_DIR / "samples" / "ec_mall_products.xlsx",
        "wholesale": ROOT_DIR / "samples" / "supplier_wholesale_products.xlsx",
    }
    path = samples.get(name)
    if path is None or not path.exists():
        raise ValueError("unknown sample")
    return read_table_from_upload(path.read_bytes(), path.name)


def is_numeric(value: str) -> bool:
    text = str(value or "").replace(",", "").strip()
    return bool(re.fullmatch(r"[-+]?[0-9]+(?:\.[0-9]+)?", text))


def detect_column_kinds(header: str, values: list[str]) -> list[str]:
    non_empty = [str(value).strip() for value in values if str(value).strip()]
    if not non_empty:
        return ["empty"]
    header_text = str(header or "").lower()
    joined = " ".join(non_empty[:8]).lower()
    kinds: list[str] = []

    numeric_ratio = sum(1 for v in non_empty if is_numeric(v)) / max(len(non_empty), 1)
    url_ratio = sum(1 for v in non_empty if re.match(r"https?://", v, re.I)) / max(len(non_empty), 1)
    jan_ratio = sum(1 for v in non_empty if re.fullmatch(r"\d{8}|\d{13}", v.replace("-", ""))) / max(len(non_empty), 1)
    date_ratio = sum(1 for v in non_empty if re.search(r"\d{4}[/-]\d{1,2}(?:[/-]\d{1,2})?", v)) / max(len(non_empty), 1)
    code_ratio = sum(1 for v in non_empty if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._/-]{2,}", v)) / max(len(non_empty), 1)

    if "jan" in header_text or "バーコード" in header or jan_ratio >= 0.65:
        kinds.append("jan")
    if url_ratio >= 0.65:
        kinds.append("url")
        if re.search(r"(image|画像|jpg|jpeg|png|webp)", header_text + " " + joined, re.I):
            kinds.append("image_url")
        else:
            kinds.append("page_url")
    if numeric_ratio >= 0.65:
        kinds.append("number")
    if numeric_ratio >= 0.65 and re.search(r"(価格|金額|単価|定価|売価|卸|cost|price)", header_text):
        kinds.append("money")
    if date_ratio >= 0.65 or re.search(r"(日|年月|date)", header_text):
        kinds.append("date")
    if code_ratio >= 0.65 and not kinds:
        kinds.append("code")
    if re.search(r"(販売中|停止|廃番|公開|非公開|available|active|inactive)", joined):
        kinds.append("status")
    if re.search(r"(黒|白|赤|青|緑|ブラック|ホワイト|ブルー|シルバー|color|カラー|色)", header_text + " " + joined):
        kinds.append("color")
    if re.search(r"(\d+(?:\.\d+)?\s*(mm|cm|m)\b|寸法|サイズ|規格|入数|s|m|l)", header_text + " " + joined, re.I):
        kinds.append("size")
    avg_length = statistics.mean([len(v) for v in non_empty]) if non_empty else 0
    if avg_length >= 10:
        kinds.append("long_text")
    if re.search(r"(概要|特徴|訴求|要約|本文|テキスト|紹介)", header_text):
        kinds.append("long_text")
    if re.search(r"(カテゴリ|分類|ジャンル|category|genre)", header_text):
        kinds.append("category")

    unique = []
    for kind in kinds or ["text"]:
        if kind not in unique:
            unique.append(kind)
    return unique


def build_column_profile(table: SourceTable, header: str) -> dict[str, Any]:
    values = [row.get(header, "") for row in table.rows]
    non_empty = [value for value in values if str(value).strip()]
    null_rate = 1 - (len(non_empty) / max(len(values), 1))
    sample_values = non_empty[:5]
    kinds = detect_column_kinds(header, sample_values)
    profile_text = (
        f"列名: {header}\n"
        f"サンプル値: {' / '.join(sample_values)}\n"
        f"値特徴: {', '.join(kinds)}"
    )
    return {
        "header": header,
        "sample_values": sample_values,
        "null_rate": round(null_rate, 2),
        "detected_kinds": kinds,
        "profile_text": profile_text,
    }


def text_similarity(a: str, b: str) -> float:
    a_norm = normalize_text(a)
    b_norm = normalize_text(b)
    if not a_norm or not b_norm:
        return 0.0
    if a_norm == b_norm:
        return 1.0
    if a_norm in b_norm or b_norm in a_norm:
        return 0.84
    return SequenceMatcher(None, a_norm, b_norm).ratio()


def keyword_score(profile: dict[str, Any], field: dict[str, Any]) -> tuple[float, list[str]]:
    header = profile["header"]
    aliases = [
        ("標準項目名", field.get("japanese_name")),
        ("論理名", field.get("logical_name")),
        ("項目コード", field.get("field_code")),
    ]
    aliases.extend(("同義語", synonym) for synonym in (field.get("synonyms") or []))
    best = 0.0
    best_alias = ""
    best_kind = ""
    for kind, alias in aliases:
        score = text_similarity(header, str(alias or ""))
        if score > best:
            best = score
            best_alias = str(alias or "")
            best_kind = kind

    header_tokens = set(tokenize(header))
    alias_tokens = set()
    for _, alias in aliases:
        alias_tokens.update(tokenize(alias))
    if header_tokens and alias_tokens:
        overlap = len(header_tokens & alias_tokens) / max(len(header_tokens), 1)
        best = max(best, min(1.0, overlap * 0.9))

    reasons = []
    if best >= 0.96:
        if best_kind == "標準項目名":
            reasons.append(f"列名が標準項目名「{best_alias}」と一致")
        elif best_kind == "同義語":
            reasons.append(f"標準項目辞書の同義語「{best_alias}」と一致")
        else:
            reasons.append(f"列名が標準項目の{best_kind}「{best_alias}」と一致")
    elif best >= 0.82:
        reasons.append(f"列名が標準項目の{best_kind or '別名'}「{best_alias}」と近い")
    elif best >= 0.62:
        reasons.append(f"列名が標準項目の{best_kind or '別名'}「{best_alias}」と部分的に一致")
    return round(best, 4), reasons


def type_score(profile: dict[str, Any], field: dict[str, Any]) -> tuple[float, list[str]]:
    kinds = set(profile.get("detected_kinds") or [])
    code = field.get("field_code")
    data_type = field.get("data_type")
    score = 0.2
    reasons: list[str] = []

    if code == "jan_code" and "jan" in kinds:
        score, reasons = 1.0, ["値がJAN/バーコード形式"]
    elif code == "image_url" and "image_url" in kinds:
        score, reasons = 1.0, ["値が画像URL形式"]
    elif code == "product_page_url" and "page_url" in kinds:
        score, reasons = 0.95, ["値が商品ページURL形式"]
    elif code in ("price", "list_price", "cost_price") and "money" in kinds:
        score, reasons = 0.90, ["値が金額・単価らしい数値"]
    elif code == "stock_quantity" and "number" in kinds:
        score, reasons = 0.72, ["値が数量らしい数値"]
    elif code == "release_date" and "date" in kinds:
        score, reasons = 0.95, ["値が日付形式"]
    elif code == "sales_status" and "status" in kinds:
        score, reasons = 0.90, ["値が販売状態を表す"]
    elif code == "color" and "color" in kinds:
        score, reasons = 0.90, ["値が色名を含む"]
    elif code == "size" and "size" in kinds:
        score, reasons = 0.86, ["値がサイズ・寸法を含む"]
    elif code in ("product_category", "maker_category") and "category" in kinds:
        score, reasons = 0.78, ["列名または値が分類情報"]
    elif data_type == "url" and "url" in kinds:
        score, reasons = 0.80, ["値がURL形式"]
    elif data_type == "number" and "number" in kinds:
        score, reasons = 0.68, ["値が数値中心"]
    elif data_type == "text" and "long_text" in kinds:
        score, reasons = 0.78, ["値が説明文に近い長さ"]
    elif data_type == "string" and ("code" in kinds or "text" in kinds or "long_text" in kinds):
        score = 0.55

    return round(score, 4), reasons


def fallback_semantic_score(profile: dict[str, Any], field: dict[str, Any]) -> tuple[float, list[str]]:
    profile_text = profile.get("profile_text", "")
    field_text = " ".join(
        [
            str(field.get("japanese_name") or ""),
            str(field.get("logical_name") or ""),
            str(field.get("description") or ""),
            str(field.get("value_hints") or ""),
            " ".join(field.get("synonyms") or []),
        ]
    )
    profile_tokens = set(tokenize(profile_text))
    field_tokens = set(tokenize(field_text))
    overlap = len(profile_tokens & field_tokens) / max(len(profile_tokens), 1) if profile_tokens else 0.0
    seq = text_similarity(profile_text[:80], field_text[:120])
    score = min(1.0, max(overlap, seq * 0.65))
    reasons = []
    if score >= 0.60:
        reasons.append("列プロファイルと標準項目説明の意味が近い")
    return round(score, 4), reasons


def candidate_status(confidence: float) -> str:
    if confidence >= 0.82:
        return "auto"
    if confidence >= 0.55:
        return "review"
    return "unmapped"


def map_column(profile: dict[str, Any], fields: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], str]:
    engine = "dictionary_candidate"
    candidates = []
    for field in fields:
        key_score, key_reasons = keyword_score(profile, field)
        t_score, type_reasons = type_score(profile, field)
        sem_score, sem_reasons = fallback_semantic_score(profile, field)
        confidence = (key_score * 0.56) + (sem_score * 0.24) + (t_score * 0.20)
        if key_score >= 0.96:
            confidence = max(confidence, 0.93)
        elif key_score >= 0.82 and t_score >= 0.68:
            confidence = max(confidence, 0.88)
        elif key_score >= 0.82:
            confidence = max(confidence, 0.82)
        elif key_score >= 0.70 and t_score >= 0.80:
            confidence = max(confidence, 0.84)
        reasons = (key_reasons + type_reasons + sem_reasons)[:4]
        if not reasons:
            reasons = ["列名・サンプル値から低信頼度候補として提示"]
        candidates.append(
            {
                "field_code": field["field_code"],
                "japanese_name": field["japanese_name"],
                "data_type": field.get("data_type"),
                "required_flag": field.get("required_flag"),
                "keyword_score": round(key_score, 3),
                "semantic_score": round(sem_score, 3),
                "type_score": round(t_score, 3),
                "confidence": round(max(0.0, min(1.0, confidence)), 3),
                "reasons": reasons,
            }
        )
    candidates.sort(key=lambda item: item["confidence"], reverse=True)
    for item in candidates:
        item["status"] = candidate_status(item["confidence"])
    return candidates[:3], engine


def build_genai_judge_input(mappings: list[dict[str, Any]], fields: list[dict[str, Any]]) -> list[dict[str, Any]]:
    fields_by_code = {field["field_code"]: field for field in fields}
    items = []
    for mapping in mappings:
        candidates = []
        for candidate in (mapping.get("candidates") or [])[:2]:
            field = fields_by_code.get(candidate.get("field_code"), {})
            candidates.append(
                {
                    "field_code": candidate.get("field_code"),
                    "japanese_name": candidate.get("japanese_name"),
                    "synonyms": (field.get("synonyms") or [])[:6],
                    "value_hints": field.get("value_hints"),
                }
            )
        items.append(
            {
                "source_header": mapping.get("source_header"),
                "sample_values": (mapping.get("sample_values") or [])[:3],
                "detected_kinds": mapping.get("detected_kinds") or [],
                "candidate_fields": candidates,
            }
        )
    return items


def judge_mappings_with_genai(
    mappings: list[dict[str, Any]],
    fields: list[dict[str, Any]],
    model_selection: str | None = None,
) -> dict[str, Any]:
    if not GENAI_JUDGE_ENABLED:
        return {"status": "skipped", "message": "PRODUCT_MAPPING_GENAI=0"}
    if ChatOCIGenAI is None or HumanMessage is None:
        return {"status": "skipped", "message": "ChatOCIGenAI is unavailable"}
    if not mappings:
        return {"status": "skipped", "message": "no mappings"}

    judge_input = build_genai_judge_input(mappings, fields)
    prompt = (
        "商品マスタ取込のヘッダーマッピング判定です。"
        "各列について、候補標準項目が妥当かを0.0から1.0で短く判定してください。\n"
        "candidate_fieldsにないfield_codeは禁止。"
        "JSON構文を厳守し、配列要素ごとのカンマを省略しない。"
        "入数/入目/入り数は在庫数ではなく標準項目にない梱包単位なので、在庫数候補があってもconfidenceは0.45以下でunmapped。"
        "製品概要/概要/特徴/訴求/本文のような列で、サンプル値が仕様・特徴文ならproduct_descriptionを高め。"
        "掲載/公開/表示/販売可否のような列で、値が公開/非公開/販売停止ならsales_statusを高め。"
        "保管棚/棚番/ロケーションは商品マスタ標準項目ではないのでconfidenceは0.35以下でunmapped。"
        "0.55未満=unmapped、0.55以上0.82未満=review、0.82以上=auto。"
        "reasonは25字程度。\n"
        "出力はJSONだけ。Markdown禁止。\n"
        "{\n"
        ' "assessments":[{"source_header":"元ヘッダー","selected_field_code":"field_code","confidence":0.0,"decision":"auto|review|unmapped","reason":"短い根拠"}]\n'
        "}\n\n"
        + json.dumps(judge_input, ensure_ascii=False, separators=(",", ":"))
    )

    raw_text = ""
    model_config = resolve_genai_model(model_selection)
    model_id = model_config["model_id"]
    token_param = str(model_config.get("max_tokens_param") or "max_tokens")
    max_output_tokens = int(model_config.get("max_output_tokens") or 1500)
    model_kwargs = {token_param: max_output_tokens}
    if model_config.get("supports_temperature", True):
        model_kwargs["temperature"] = 0
    expected_headers = [str(item.get("source_header") or "") for item in judge_input]
    started = time.perf_counter()
    try:
        llm = ChatOCIGenAI(
            model_id=model_id,
            service_endpoint=model_config["endpoint"],
            compartment_id=COMPARTMENT_ID,
            model_kwargs=model_kwargs,
            **OCI_CHAT_AUTH,
        )
        response = llm.invoke([HumanMessage(content=prompt)])
        raw_text = extract_llm_text(response)
        try:
            parsed = normalize_assessment_payload(parse_json_object(raw_text))
        except Exception:
            parsed = coerce_mapping_judgment_json(llm, raw_text, expected_headers)
        parsed["status"] = "success"
        parsed["model_key"] = model_config["key"]
        parsed["model_label"] = model_config["label"]
        parsed["model_id"] = model_id
        parsed["elapsed_ms"] = round((time.perf_counter() - started) * 1000, 1)
        return parsed
    except Exception as exc:
        return {
            "status": "error",
            "message": f"{exc.__class__.__name__}: {exc}",
            "model_key": model_config["key"],
            "model_label": model_config["label"],
            "model_id": model_id,
            "elapsed_ms": round((time.perf_counter() - started) * 1000, 1),
            "raw_preview": str(raw_text or "")[:5000],
        }


def apply_genai_judgment(mappings: list[dict[str, Any]], judgment: dict[str, Any]) -> None:
    if judgment.get("status") != "success":
        return
    assessments = {
        str(item.get("source_header") or ""): item
        for item in (judgment.get("assessments") or [])
        if isinstance(item, dict)
    }
    for mapping in mappings:
        assessment = assessments.get(str(mapping.get("source_header") or ""))
        if not assessment:
            continue

        candidate_judgments = {
            str(item.get("field_code") or ""): item
            for item in (assessment.get("candidates") or [])
            if isinstance(item, dict)
        }
        for candidate in mapping.get("candidates") or []:
            code = str(candidate.get("field_code") or "")
            item = candidate_judgments.get(code)
            if not item:
                continue
            try:
                llm_confidence = max(0.0, min(1.0, float(item.get("llm_confidence"))))
            except Exception:
                continue
            candidate["heuristic_confidence"] = candidate.get("confidence")
            candidate["llm_confidence"] = round(llm_confidence, 3)
            candidate["confidence"] = round(llm_confidence, 3)
            candidate["status"] = candidate_status(llm_confidence)
            reason = str(item.get("reason") or "").strip()
            if reason:
                candidate["reasons"] = [f"生成AI判定: {reason}"] + (candidate.get("reasons") or [])[:2]

        candidates = mapping.get("candidates") or []
        selected_code = str(assessment.get("selected_field_code") or "")
        selected = next((candidate for candidate in candidates if str(candidate.get("field_code") or "") == selected_code), None)
        if selected is not None:
            candidates.sort(key=lambda candidate: 1 if candidate is selected else 0, reverse=True)
        else:
            candidates.sort(key=lambda candidate: candidate.get("confidence") or 0, reverse=True)

        top = candidates[0] if candidates else None
        if top:
            decision = str(assessment.get("decision") or "").strip().lower()
            if decision in ("auto", "review", "unmapped"):
                top["status"] = decision
            try:
                selected_confidence = max(0.0, min(1.0, float(assessment.get("confidence", assessment.get("selected_confidence")))))
                top["llm_confidence"] = round(selected_confidence, 3)
                top["confidence"] = round(selected_confidence, 3)
            except Exception:
                pass
            reason = str(assessment.get("reason") or "").strip()
            if reason:
                existing = top.get("reasons") or []
                top["reasons"] = [f"生成AI判定: {reason}"] + [r for r in existing if not str(r).startswith("生成AI判定:")][:2]


def resolve_duplicate_targets(mappings: list[dict[str, Any]]) -> None:
    winners: dict[str, dict[str, Any]] = {}
    for mapping in mappings:
        top = mapping["candidates"][0] if mapping.get("candidates") else None
        if not top or top["status"] == "unmapped":
            continue
        code = top["field_code"]
        current = winners.get(code)
        if current is None or top["confidence"] > current["candidates"][0]["confidence"]:
            winners[code] = mapping

    for mapping in mappings:
        top = mapping["candidates"][0] if mapping.get("candidates") else None
        if not top or top["status"] == "unmapped":
            continue
        winner = winners.get(top["field_code"])
        if winner is not None and winner is not mapping:
            top["status"] = "review"
            top["reasons"] = [f"同じ標準項目は「{winner['source_header']}」も候補。重複のため確認"] + top["reasons"][:3]


def build_preview(table: SourceTable, mappings: list[dict[str, Any]]) -> dict[str, Any]:
    mapped_headers = []
    for mapping in mappings:
        top = mapping["candidates"][0] if mapping.get("candidates") else None
        if not top or top["status"] == "unmapped":
            continue
        mapped_headers.append(
            {
                "source_header": mapping["source_header"],
                "target_header": top["japanese_name"],
                "field_code": top["field_code"],
                "status": top["status"],
            }
        )
    rows = []
    for source_row in table.rows[:MAX_PREVIEW_ROWS]:
        item = {}
        for header in mapped_headers:
            item[header["target_header"]] = source_row.get(header["source_header"], "")
        rows.append(item)
    return {"headers": mapped_headers, "rows": rows}


def build_mapping_summary(table: SourceTable, mappings: list[dict[str, Any]], started: float, engine: str) -> dict[str, Any]:
    return {
        "columns": len(table.headers),
        "rows_sampled": len(table.rows),
        "auto": sum(1 for m in mappings if m["candidates"][0]["status"] == "auto"),
        "review": sum(1 for m in mappings if m["candidates"][0]["status"] == "review"),
        "unmapped": sum(1 for m in mappings if m["candidates"][0]["status"] == "unmapped"),
        "elapsed_ms": round((time.perf_counter() - started) * 1000, 1),
        "engine": engine,
    }


def analyze_source_table(table: SourceTable, model_selection: str | None = None) -> dict[str, Any]:
    started = time.perf_counter()
    fields, dictionary_status = load_standard_fields()
    selected_model = resolve_genai_model(model_selection)
    profiles = [build_column_profile(table, header) for header in table.headers]
    mappings = []
    engines = set()
    for profile in profiles:
        candidates, engine = map_column(profile, fields)
        engines.add(engine)
        mappings.append(
            {
                "source_header": profile["header"],
                "sample_values": profile["sample_values"],
                "null_rate": profile["null_rate"],
                "detected_kinds": profile["detected_kinds"],
                "candidates": candidates,
            }
        )
    resolve_duplicate_targets(mappings)
    genai_judgment = judge_mappings_with_genai(mappings, fields, selected_model["key"])
    apply_genai_judgment(mappings, genai_judgment)
    resolve_duplicate_targets(mappings)
    preview = build_preview(table, mappings)
    base_engine = "ADB dictionary candidates"
    if genai_judgment.get("status") == "success":
        engine = f"{base_engine} + {genai_judgment.get('model_label') or genai_judgment.get('model_id')} judgment"
    else:
        engine = base_engine
    summary = build_mapping_summary(table, mappings, started, engine)
    return {
        "status": "success",
        "source": {
            "filename": table.filename,
            "encoding": table.encoding,
            "headers": table.headers,
            "rows": table.rows[:MAX_PREVIEW_ROWS],
        },
        "dictionary": dictionary_status,
        "selected_model": {
            "key": selected_model["key"],
            "label": selected_model["label"],
            "model_id": selected_model["model_id"],
        },
        "summary": summary,
        "genai_judgment": {
            "status": genai_judgment.get("status"),
            "model_key": genai_judgment.get("model_key"),
            "model_label": genai_judgment.get("model_label"),
            "model_id": genai_judgment.get("model_id"),
            "elapsed_ms": genai_judgment.get("elapsed_ms"),
            "message": genai_judgment.get("message"),
            "raw_preview": genai_judgment.get("raw_preview"),
        },
        "mappings": mappings,
        "preview": preview,
    }


QUALITY_SAMPLE_RECORD = {
    "product_id": "P-778210",
    "sku": "SKU-SENSOR-WTH20",
    "product_name": "ワイヤレス温湿度ロガー WTH-20",
    "product_description": "Bluetooth対応の温湿度センサー。データ記録、スマートフォン連携、USB充電に対応。",
    "jan_code": "4549995677539",
    "maker": "Asteria Instruments",
    "brand": "環境測定シリーズ",
    "product_category": "食品・飲料 > ソフトドリンク",
    "maker_category": "IoTセンサー/環境測定",
    "price": "980000",
    "list_price": "1200000",
    "cost_price": "650000",
    "tax_type": "軽減税率",
    "stock_quantity": "12",
    "sales_status": "販売中",
    "image_url": "https://example.com/images/wth20.jpg",
    "product_page_url": "https://supplier.example.com/products/wth-20",
    "size": "500ml",
    "color": "ホワイト",
    "release_date": "2025-04-10",
}

QUALITY_ALLOWED = {
    "tax_type": {"税込", "税抜", "非課税", "軽減税率"},
    "sales_status": {"販売中", "販売停止", "廃番", "予約受付", "下書き"},
    "color": {"ブラック", "ホワイト", "ブルー", "レッド", "グリーン", "シルバー", "青", "白", "黒", "赤", "緑"},
}

QUALITY_CATEGORY_BASELINES = {
    "食品・飲料": {"price_median": 350, "price_max_multiplier": 20},
    "スマートフォン": {"price_median": 98000, "price_max_multiplier": 4},
    "計測機器": {"price_median": 12800, "price_max_multiplier": 12},
    "生活家電": {"price_median": 48000, "price_max_multiplier": 8},
    "オーディオ": {"price_median": 18000, "price_max_multiplier": 10},
    "日用品": {"price_median": 900, "price_max_multiplier": 30},
    "その他": {"price_median": 10000, "price_max_multiplier": 20},
}

QUALITY_KNOWN_DUPLICATES = {
    "product_id": {"P-100238"},
    "sku": {"SKU-WTH20-MIX"},
    "jan_code": {"4902102072618"},
}


def quality_str(record: dict[str, Any], field_code: str) -> str:
    return str(record.get(field_code) or "").strip()


def quality_number(value: Any) -> float | None:
    text = str(value or "").strip()
    if not text:
        return None
    normalized = re.sub(r"[,\s円¥￥]", "", text)
    try:
        return float(normalized)
    except ValueError:
        return None


def quality_issue(
    field_code: str,
    severity: str,
    issue_type: str,
    message: str,
    current_value: Any,
    suggestion: str,
    method: str,
    related_fields: list[str] | None = None,
) -> dict[str, Any]:
    return {
        "field_code": field_code,
        "severity": severity,
        "issue_type": issue_type,
        "message": message,
        "current_value": "" if current_value is None else str(current_value),
        "suggestion": suggestion,
        "method": method,
        "related_fields": related_fields or [field_code],
    }


def jan_check_digit_ok(value: str) -> bool:
    if not re.fullmatch(r"\d{8}|\d{13}", value or ""):
        return False
    digits = [int(ch) for ch in value]
    body = digits[:-1]
    check = digits[-1]
    if len(digits) == 13:
        total = sum(num if idx % 2 == 0 else num * 3 for idx, num in enumerate(body))
    else:
        total = sum(num * 3 if idx % 2 == 0 else num for idx, num in enumerate(body))
    return (10 - total % 10) % 10 == check


def quality_url_ok(value: str) -> bool:
    return bool(re.fullmatch(r"https?://[^\s/$.?#].[^\s]*", value or "", re.I))


def quality_category_family(category: str) -> str:
    head = (category or "").split(">")[0].strip()
    for family in QUALITY_CATEGORY_BASELINES:
        if family != "その他" and family in head:
            return family
    if any(word in category for word in ("センサー", "計測", "測定", "ロガー")):
        return "計測機器"
    return "その他"


def run_quality_rule_checks(record: dict[str, Any]) -> list[dict[str, Any]]:
    issues: list[dict[str, Any]] = []
    field_by_code = {field["field_code"]: field for field in FALLBACK_FIELDS}

    for field_code, field in field_by_code.items():
        value = quality_str(record, field_code)
        if field.get("required_flag") == "Y" and not value:
            issues.append(quality_issue(field_code, "critical", "必須項目欠損", "必須項目が未入力です。", value, "仕入先原票または公開情報補完から値を確認してください。", "形式チェック"))

    for field_code in ("product_id", "sku"):
        value = quality_str(record, field_code)
        if value and not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{2,40}", value):
            issues.append(quality_issue(field_code, "warning", "形式違反", "管理コードとして使いにくい文字や長さが含まれます。", value, "英数字、ハイフン、アンダースコア中心の形式へ寄せてください。", "形式チェック"))
        if value and value in QUALITY_KNOWN_DUPLICATES.get(field_code, set()):
            issues.append(quality_issue(field_code, "warning", "重複候補", "既存商品マスタに同じコードが存在する想定です。", value, "既存レコードへの上書きか新規登録か確認してください。", "形式チェック"))

    product_name = quality_str(record, "product_name")
    description = quality_str(record, "product_description")
    if product_name and len(product_name) < 6:
        issues.append(quality_issue("product_name", "warning", "情報不足", "商品名が短く、商品特定に必要な情報が不足しています。", product_name, "ブランド、型番、容量、色などを含めてください。", "意味整合性チェック"))
    if description and len(description) < 12:
        issues.append(quality_issue("product_description", "info", "説明不足", "商品説明が短く、検索や審査の根拠として弱いです。", description, "用途、仕様、特徴を1文以上追加してください。", "意味整合性チェック"))

    jan = quality_str(record, "jan_code")
    if jan:
        if not re.fullmatch(r"\d{8}|\d{13}", jan):
            issues.append(quality_issue("jan_code", "critical", "JAN形式違反", "JANコードは8桁または13桁の数字である必要があります。", jan, "数字のみのJAN/GTINを入力してください。", "形式チェック"))
        elif not jan_check_digit_ok(jan):
            issues.append(quality_issue("jan_code", "warning", "チェックデジット不一致", "JANコードのチェックデジットが一致しません。", jan, "仕入先原票または商品外装のバーコードを確認してください。", "形式チェック"))
        if jan in QUALITY_KNOWN_DUPLICATES["jan_code"]:
            issues.append(quality_issue("jan_code", "warning", "JAN重複候補", "既存商品に同じJANが存在する想定です。", jan, "新規登録ではなく既存更新の可能性を確認してください。", "形式チェック"))

    maker = quality_str(record, "maker")
    brand = quality_str(record, "brand")
    combined_text = f"{product_name} {description} {quality_str(record, 'product_category')} {quality_str(record, 'maker_category')}".lower()
    if maker and brand and maker != brand and {"apple", "coca-cola", "コカ", "アップル"} & set(re.findall(r"[a-zA-Z-]+|[ァ-ヶー一-龠]+", f"{maker} {brand}".lower())):
        issues.append(quality_issue("brand", "warning", "メーカー/ブランド矛盾", "メーカーとブランドが別商品の文脈に見えます。", f"{maker} / {brand}", "JANまたは公開情報補完でメーカー・ブランドを再確認してください。", "意味整合性チェック", ["maker", "brand", "product_name"]))

    category = quality_str(record, "product_category")
    category_family = quality_category_family(category)
    if not category:
        issues.append(quality_issue("product_category", "critical", "カテゴリ欠損", "商品カテゴリが未入力です。", category, "標準カテゴリ候補から選択してください。", "辞書チェック"))
    if "食品" in category and re.search(r"bluetooth|usb|センサー|ロガー|温湿度|充電|計測", combined_text, re.I):
        issues.append(quality_issue("product_category", "critical", "カテゴリ意味矛盾", "食品カテゴリですが、商品名・説明はセンサー/計測機器の文脈です。", category, "計測機器、IoT機器などのカテゴリを確認してください。", "意味整合性チェック", ["product_name", "product_description", "product_category"]))
    maker_category = quality_str(record, "maker_category")
    if maker_category and "食品" in category and re.search(r"sensor|センサー|iot|測定|計測", maker_category, re.I):
        issues.append(quality_issue("maker_category", "warning", "仕入先カテゴリ不整合", "仕入先カテゴリと標準カテゴリの粒度・文脈が合っていません。", maker_category, "標準カテゴリとの対応表を確認してください。", "項目間整合性チェック", ["maker_category", "product_category"]))

    price = quality_number(record.get("price"))
    list_price = quality_number(record.get("list_price"))
    cost_price = quality_number(record.get("cost_price"))
    baseline = QUALITY_CATEGORY_BASELINES.get(category_family, QUALITY_CATEGORY_BASELINES["その他"])
    if price is None:
        if quality_str(record, "price"):
            issues.append(quality_issue("price", "critical", "数値形式違反", "販売価格が数値として解釈できません。", record.get("price"), "円記号やカンマ以外の文字を取り除き、数値で入力してください。", "形式チェック"))
    else:
        if price <= 0:
            issues.append(quality_issue("price", "critical", "販売価格異常", "販売価格が0以下です。", price, "販売価格を確認してください。", "範囲/統計チェック"))
        if price > baseline["price_median"] * baseline["price_max_multiplier"]:
            issues.append(quality_issue("price", "critical", "価格桁違い候補", f"{category_family}カテゴリ中央値の約{round(price / baseline['price_median'], 1)}倍です。", price, "カテゴリや価格桁を仕入先原票と照合してください。", "範囲/統計チェック"))
    if list_price is not None and price is not None and list_price < price:
        issues.append(quality_issue("list_price", "warning", "価格逆転", "定価が販売価格を下回っています。", list_price, "定価/販売価格の取り違えを確認してください。", "項目間整合性チェック", ["list_price", "price"]))
    if cost_price is not None and price is not None and cost_price > price:
        issues.append(quality_issue("cost_price", "warning", "粗利異常", "仕入価格が販売価格を上回っています。", cost_price, "仕入価格、販売価格、税区分を確認してください。", "項目間整合性チェック", ["cost_price", "price"]))

    tax_type = quality_str(record, "tax_type")
    if tax_type and tax_type not in QUALITY_ALLOWED["tax_type"]:
        issues.append(quality_issue("tax_type", "warning", "許容値外", "税区分が許容値に含まれていません。", tax_type, "税込/税抜/非課税/軽減税率から選択してください。", "辞書チェック"))
    if tax_type == "軽減税率" and not any(word in category for word in ("食品", "飲料")):
        issues.append(quality_issue("tax_type", "warning", "税区分カテゴリ矛盾", "軽減税率ですが、食品・飲料カテゴリではありません。", tax_type, "カテゴリまたは税区分を確認してください。", "項目間整合性チェック", ["tax_type", "product_category"]))

    stock = quality_number(record.get("stock_quantity"))
    status = quality_str(record, "sales_status")
    if stock is None and quality_str(record, "stock_quantity"):
        issues.append(quality_issue("stock_quantity", "critical", "数値形式違反", "在庫数が数値として解釈できません。", record.get("stock_quantity"), "整数または小数で入力してください。", "形式チェック"))
    elif stock is not None and stock < 0:
        issues.append(quality_issue("stock_quantity", "critical", "在庫数異常", "在庫数が負数です。", stock, "入出庫差分または予約引当数を確認してください。", "範囲/統計チェック"))
    if status and status not in QUALITY_ALLOWED["sales_status"]:
        issues.append(quality_issue("sales_status", "warning", "許容値外", "販売ステータスが許容値に含まれていません。", status, "販売中/販売停止/廃番/予約受付/下書きから選択してください。", "辞書チェック"))
    if status == "販売中" and stock is not None and stock < 0:
        issues.append(quality_issue("sales_status", "critical", "販売状態矛盾", "販売中ですが在庫数が負数です。", status, "販売停止または在庫補正が必要です。", "項目間整合性チェック", ["sales_status", "stock_quantity"]))

    for field_code in ("image_url", "product_page_url"):
        url = quality_str(record, field_code)
        if url and not quality_url_ok(url):
            issues.append(quality_issue(field_code, "critical", "URL形式違反", "URL形式ではありません。", url, "https:// から始まる有効なURLを入力してください。", "形式チェック"))
    image_url = quality_str(record, "image_url")
    if image_url and quality_url_ok(image_url) and not re.search(r"\.(jpg|jpeg|png|webp|gif)(\?|$)", image_url, re.I):
        issues.append(quality_issue("image_url", "info", "画像URL拡張子確認", "画像URLとして一般的な拡張子が確認できません。", image_url, "画像配信URLかどうか確認してください。", "形式チェック"))

    size = quality_str(record, "size")
    if size and "食品" in category and re.search(r"\bmm\b|\bcm\b|\bm\b|インチ|inch", size, re.I):
        issues.append(quality_issue("size", "warning", "サイズ単位不整合", "食品カテゴリに対して寸法系の単位が入力されています。", size, "容量/内容量か寸法かを確認してください。", "意味整合性チェック", ["size", "product_category"]))
    if size and re.search(r"ml|l|kg|g", size, re.I) and re.search(r"センサー|ロガー|ケーブル|usb|bluetooth", combined_text, re.I):
        issues.append(quality_issue("size", "warning", "単位意味不整合", "機器系の商品文脈に対して容量/重量単位が入力されています。", size, "寸法・重量・容量のどの項目かを確認してください。", "意味整合性チェック", ["size", "product_name", "product_description"]))

    color = quality_str(record, "color")
    if color and color not in QUALITY_ALLOWED["color"]:
        issues.append(quality_issue("color", "info", "色名辞書外", "色名が標準色辞書に含まれていません。", color, "表記ゆれか独自色名か確認してください。", "辞書チェック"))
    if color in {"青", "ブルー"} and re.search(r"white|ホワイト|白", product_name, re.I):
        issues.append(quality_issue("color", "warning", "商品名との色不一致", "商品名とカラー項目の色が一致しません。", color, "商品名またはカラー項目を確認してください。", "項目間整合性チェック", ["color", "product_name"]))

    release_date = quality_str(record, "release_date")
    if release_date:
        try:
            parsed_date = datetime.strptime(release_date, "%Y-%m-%d").date()
            today = datetime.now().date()
            if parsed_date > today and status == "販売中":
                issues.append(quality_issue("release_date", "warning", "発売日/販売状態矛盾", "未来日の発売日ですが販売ステータスが販売中です。", release_date, "予約受付または発売日を確認してください。", "項目間整合性チェック", ["release_date", "sales_status"]))
        except ValueError:
            issues.append(quality_issue("release_date", "warning", "日付形式違反", "発売日はYYYY-MM-DD形式で入力してください。", release_date, "日付形式を補正してください。", "形式チェック"))

    severity_rank = {"critical": 0, "warning": 1, "info": 2}
    return sorted(issues, key=lambda item: (severity_rank.get(item["severity"], 9), item["field_code"], item["issue_type"]))


def fallback_quality_insight(record: dict[str, Any], issues: list[dict[str, Any]]) -> dict[str, Any]:
    critical = sum(1 for item in issues if item["severity"] == "critical")
    warning = sum(1 for item in issues if item["severity"] == "warning")
    semantic = [item for item in issues if item["method"] == "意味整合性チェック"]
    if critical or warning:
        insight = "このレコードは複数項目にまたがる不整合があり、単独項目の入力ミスではなく、別商品の情報混在やカテゴリ誤登録の可能性があります。"
    else:
        insight = "重大な異常は見つかっていません。形式、価格、項目間整合性は概ね安定しています。"
    actions = []
    if any(item["field_code"] == "jan_code" for item in issues):
        actions.append("JANコードを起点に公開情報補完を再実行してください。")
    if any(item["field_code"] == "price" for item in issues):
        actions.append("販売価格・定価・仕入価格を仕入先原票と照合してください。")
    if semantic:
        actions.append("商品名・説明・カテゴリ・メーカー/ブランドを同じ商品文脈に揃えてください。")
    if not actions:
        actions.append("検知結果を確認し、必要に応じて承認済みレコードとして扱ってください。")
    return {
        "status": "fallback",
        "model_label": "Local audit summary",
        "overall_insight": insight,
        "priority_actions": actions[:4],
        "ai_findings": [],
        "semantic_issues": [
            {
                "fields": item["related_fields"],
                "severity": item["severity"],
                "issue_type": item["issue_type"],
                "reason": item["message"],
                "suggested_action": item["suggestion"],
            }
            for item in semantic[:4]
        ],
    }


def normalize_quality_ai_findings(parsed: Any, record: dict[str, Any]) -> list[dict[str, Any]]:
    if not isinstance(parsed, list):
        return []
    normalized: list[dict[str, Any]] = []
    severity_rank = {"critical": "critical", "warning": "warning", "info": "info"}
    field_codes = {field["field_code"] for field in FALLBACK_FIELDS}
    for item in parsed[:8]:
        if not isinstance(item, dict):
            continue
        field_code = str(item.get("field_code") or "").strip()
        if field_code not in field_codes:
            continue
        severity = severity_rank.get(str(item.get("severity") or "").strip().lower(), "warning")
        related_fields = item.get("related_fields")
        if not isinstance(related_fields, list):
            related_fields = [field_code]
        related_fields = [str(field).strip() for field in related_fields if str(field).strip() in field_codes]
        if field_code not in related_fields:
            related_fields.insert(0, field_code)
        confidence_raw = item.get("confidence", 0.65)
        try:
            confidence = max(0.0, min(1.0, float(confidence_raw)))
        except (TypeError, ValueError):
            confidence = 0.65
        normalized.append({
            "field_code": field_code,
            "related_fields": related_fields[:5],
            "severity": severity,
            "issue_type": str(item.get("issue_type") or "AI追加確認").strip()[:80],
            "message": str(item.get("reason") or item.get("message") or "項目値が商品マスタ項目の意味と合わない可能性があります。").strip()[:240],
            "current_value": str(item.get("current_value") if item.get("current_value") is not None else record.get(field_code, "")).strip()[:240],
            "suggestion": str(item.get("suggestion") or item.get("suggested_action") or "レビュー担当者が原票や公開情報と照合してください。").strip()[:240],
            "confidence": confidence,
            "method": "生成AI意味チェック",
            "source": "genai",
        })
    return normalized


def generate_quality_ai_insight(record: dict[str, Any], issues: list[dict[str, Any]], model_selection: str | None = None) -> dict[str, Any]:
    if not QUALITY_GENAI_ENABLED:
        fallback = fallback_quality_insight(record, issues)
        fallback["status"] = "disabled"
        fallback["message"] = "PRODUCT_QUALITY_GENAI is not enabled; using local audit summary."
        return fallback
    if ChatOCIGenAI is None or HumanMessage is None:
        return fallback_quality_insight(record, issues)
    selected_model = resolve_genai_model(model_selection)
    prompt_payload = {
        "product_record": record,
        "detected_issues": issues[:20],
        "field_dictionary": [
            {
                "field_code": field["field_code"],
                "japanese_name": field["japanese_name"],
                "data_type": field["data_type"],
                "value_hints": field.get("value_hints"),
                "description": field["description"],
            }
            for field in FALLBACK_FIELDS
        ],
        "allowed_values": {key: sorted(value) for key, value in QUALITY_ALLOWED.items()},
    }
    prompt = f"""
あなたは商品マスタの意味監査AIです。以下の1商品レコード、項目定義、ルール検知結果を見て、監査担当者向けのインサイトと、ルールでは拾いにくい追加確認候補をJSONだけで返してください。

制約:
- 入力データにない事実は断定しない。
- 形式/数値/項目間チェックの結果を尊重する。
- 追加確認候補は、商品名、説明、カテゴリ、メーカー、ブランド、カラー、サイズ、税区分などの文脈から判断する。
- 既存のルール検知と完全に同じ内容は原則としてai_findingsに重複出力しない。
- ただし、辞書外・形式注意などの低重要度ルールに対して「値の意味種別が項目と違う」と説明できる場合は、ai_findingsで補強してよい。
- colorに「明るい」、sizeに「大きめ」、brandに「高品質」のような、項目値として曖昧または意味種別が違う値を優先して拾う。
- 断定しすぎず、レビュー候補として扱う。confidenceは0.0から1.0で返す。
- 修正を自動確定せず、レビュー担当者が確認すべき優先順を提示する。

返却JSON:
{{
  "overall_insight": "全体所見を2文以内で",
  "priority_actions": ["優先対応1", "優先対応2", "優先対応3"],
  "ai_findings": [
    {{
      "field_code": "color",
      "related_fields": ["color", "product_name"],
      "severity": "critical|warning|info",
      "issue_type": "項目意味違いなど",
      "reason": "なぜレビュー候補か",
      "current_value": "現在値",
      "suggestion": "確認または補正の観点",
      "confidence": 0.82
    }}
  ],
  "semantic_issues": [
    {{
      "fields": ["product_name", "product_category"],
      "severity": "critical|warning|info",
      "issue_type": "カテゴリ矛盾など",
      "reason": "理由",
      "suggested_action": "推奨アクション"
    }}
  ]
}}

入力:
{json.dumps(prompt_payload, ensure_ascii=False, indent=2)}
""".strip()
    try:
        model_kwargs = {
            "temperature": 0,
            "max_tokens": selected_model.get("max_output_tokens", 1400),
        }
        if selected_model.get("max_tokens_param") == "max_completion_tokens":
            model_kwargs = {"temperature": 0, "max_completion_tokens": selected_model.get("max_output_tokens", 1400)}
        if selected_model.get("supports_temperature") is False:
            model_kwargs.pop("temperature", None)
        llm = ChatOCIGenAI(
            model_id=selected_model["model_id"],
            service_endpoint=selected_model["endpoint"],
            compartment_id=COMPARTMENT_ID,
            model_kwargs=model_kwargs,
            **OCI_CHAT_AUTH,
        )
        raw_text = response_text(llm.invoke([HumanMessage(content=prompt)]))
        parsed = parse_json_response(raw_text)
        fallback = fallback_quality_insight(record, issues)
        return {
            "status": "success",
            "model_key": selected_model["key"],
            "model_label": selected_model["label"],
            "model_id": selected_model["model_id"],
            "overall_insight": str(parsed.get("overall_insight") or fallback["overall_insight"]),
            "priority_actions": parsed.get("priority_actions") if isinstance(parsed.get("priority_actions"), list) else fallback["priority_actions"],
            "ai_findings": normalize_quality_ai_findings(parsed.get("ai_findings"), record),
            "semantic_issues": parsed.get("semantic_issues") if isinstance(parsed.get("semantic_issues"), list) else fallback["semantic_issues"],
        }
    except Exception as exc:
        fallback = fallback_quality_insight(record, issues)
        fallback["status"] = "error"
        fallback["message"] = str(exc)
        return fallback


def analyze_product_quality(record: dict[str, Any], model_selection: str | None = None) -> dict[str, Any]:
    normalized_record = {field["field_code"]: quality_str(record, field["field_code"]) for field in FALLBACK_FIELDS}
    issues = run_quality_rule_checks(normalized_record)
    ai_insight = generate_quality_ai_insight(normalized_record, issues, model_selection)
    ai_findings = ai_insight.get("ai_findings") if isinstance(ai_insight.get("ai_findings"), list) else []
    return {
        "status": "success",
        "record": normalized_record,
        "summary": {
            "field_count": len(FALLBACK_FIELDS),
            "rule_count": 54,
            "issue_count": len(issues),
            "ai_finding_count": len(ai_findings),
            "critical": sum(1 for item in issues if item["severity"] == "critical"),
            "warning": sum(1 for item in issues if item["severity"] == "warning"),
            "info": sum(1 for item in issues if item["severity"] == "info"),
        },
        "issues": issues,
        "ai_findings": ai_findings,
        "ai_insight": ai_insight,
    }


def duplicate_product(
    product_id: str,
    sku: str,
    product_name: str,
    product_description: str,
    jan_code: str,
    maker: str,
    brand: str,
    product_category: str,
    maker_category: str,
    price: str,
    size: str,
    color: str = "",
    release_date: str = "2025-04-01",
) -> dict[str, Any]:
    price_value = int(price)
    return {
        "product_id": product_id,
        "sku": sku,
        "product_name": product_name,
        "product_description": product_description,
        "jan_code": jan_code,
        "maker": maker,
        "brand": brand,
        "product_category": product_category,
        "maker_category": maker_category,
        "price": price,
        "list_price": str(round(price_value * 1.08)),
        "cost_price": str(round(price_value * 0.58)),
        "tax_type": "税込",
        "stock_quantity": "24",
        "sales_status": "販売中",
        "image_url": "",
        "product_page_url": "",
        "size": size,
        "color": color,
        "release_date": release_date,
    }


DUPLICATE_SAMPLE_PRODUCTS: list[dict[str, Any]] = [
    duplicate_product("P-5001", "NC-GAN65C-WH", "NexaCharge USB-C PD 65W GaN急速充電器 ホワイト", "USB-C Power Delivery 65W対応のGaN急速充電器。ノートPC、タブレット、スマートフォンを1ポートで高速充電できます。", "4900001005001", "NexaCharge", "NexaCharge", "PCアクセサリ > 充電器", "GaN USB-C charger", "5980", "65W", "ホワイト", "2025-06-12"),
    duplicate_product("P-5028", "NXA-PD65-GA-W", "Type-C GaN Power Adapter 65W White", "GaN採用のUSB Type-C PD 65W電源アダプタ。MacBookクラスのPC充電とスマホ急速充電に対応。", "4900001099928", "Nexa Charge", "NexaCharge", "スマホアクセサリ > ACアダプタ", "USB-C PD adapter", "6180", "65W", "白", "2025-06-12"),
    duplicate_product("P-3301", "AS-WTH20-LOGGER", "ワイヤレス温湿度ロガー WTH-20", "Bluetooth対応の温湿度ロガー。温度と湿度を記録し、専用アプリで環境データを確認できます。", "4580001234501", "Asteria Instruments", "Asteria", "計測機器 > センサー", "IoTセンサー/環境測定", "12800", "68mm x 68mm x 22mm", "ホワイト", "2025-04-10"),
    duplicate_product("P-3312", "AST-BT-ENV-W20", "Bluetooth環境センサー WTH20", "スマホ連携できる温度湿度センサー。Bluetoothで温湿度ログを取得し、アプリで環境モニタリングできます。", "4580001298742", "Asteria", "Asteria", "IoT機器 > 環境測定", "温湿度ロガー", "12600", "68 x 68 x 22mm", "白", "2025-04-10"),
    duplicate_product("P-1001", "IP17E-128-WH", "Apple iPhone 17e 128GB White", "6.1インチ有機EL、128GBストレージのホワイトモデル。SIMフリー端末。", "4549995677539", "Apple", "Apple", "スマートフォン", "iPhone", "99800", "128GB", "ホワイト", "2026-03-14"),
    duplicate_product("P-1048", "IP17E-128-BK", "Apple iPhone 17e 128GB Black", "6.1インチ有機EL、128GBストレージのブラックモデル。SIMフリー端末。", "4549995677546", "Apple", "Apple", "スマートフォン", "iPhone", "99800", "128GB", "ブラック", "2026-03-14"),
    duplicate_product("P-1204", "PAD-10-AIR-GR", "OrionPad Air 10.9 グレー", "10.9インチタブレット。動画視聴、電子書籍、学習用途向けのWi-Fiモデル。", "4570011001204", "Orion Mobile", "OrionPad", "タブレット", "Android tablet", "42800", "10.9インチ", "グレー"),
    duplicate_product("P-1402", "NB-STAND-AL-SV", "アルミノートPCスタンド 折りたたみ式", "13から16インチノートPCに対応する折りたたみ式アルミスタンド。角度調整可能。", "4570011001402", "DeskFit", "DeskFit", "PCアクセサリ > スタンド", "Laptop stand", "3480", "13-16インチ", "シルバー"),
    duplicate_product("P-2101", "CBL-USBC-2M-BK", "高耐久 USB-C ケーブル 2m ブラック", "USB-C to USB-Cケーブル。ナイロン編組で耐久性が高い2mモデル。", "4548736132566", "Okamura Tech", "Okamura Tech", "アクセサリ > ケーブル", "USB-C cable", "1980", "2m", "ブラック", "2025-10-01"),
    duplicate_product("P-2110", "CBL-USBC-1M-BK", "高耐久 USB-C ケーブル 1m ブラック", "USB-C to USB-Cケーブル。ナイロン編組で持ち運びしやすい1mモデル。", "4548736132573", "Okamura Tech", "Okamura Tech", "アクセサリ > ケーブル", "USB-C cable", "1480", "1m", "ブラック", "2025-10-01"),
    duplicate_product("P-2120", "HDMI-4K-2M", "4K HDMIケーブル 2m", "4K/60Hz映像出力に対応したHDMIケーブル。テレビ、モニター、ゲーム機向け。", "4570011002120", "VisionLink", "VisionLink", "AVアクセサリ > ケーブル", "HDMI cable", "1280", "2m", "ブラック"),
    duplicate_product("P-2301", "MOUSE-WL-SL", "静音ワイヤレスマウス シルバー", "2.4GHz無線接続の静音マウス。USBレシーバー付属、左右対称デザイン。", "4570011002301", "DeskFit", "DeskFit", "PC周辺機器 > マウス", "Wireless mouse", "2480", "M", "シルバー"),
    duplicate_product("P-2302", "KB-BT-78-WH", "Bluetooth薄型キーボード 78キー", "タブレットとPCで利用できるBluetoothキーボード。日本語配列、薄型設計。", "4570011002302", "DeskFit", "DeskFit", "PC周辺機器 > キーボード", "Bluetooth keyboard", "3980", "78キー", "ホワイト"),
    duplicate_product("P-2401", "SSD-P500-BK", "ポータブルSSD 500GB USB 3.2", "USB 3.2 Gen2対応の外付けSSD。写真、動画、業務データの高速転送向け。", "4570011002401", "DataNest", "DataNest", "ストレージ > SSD", "Portable SSD", "7980", "500GB", "ブラック"),
    duplicate_product("P-2402", "SDXC-128-U3", "SDXCメモリーカード 128GB UHS-I U3", "4K動画撮影に対応したSDXCカード。カメラ、ビデオカメラ向け。", "4570011002402", "DataNest", "DataNest", "ストレージ > メモリーカード", "SD card", "2980", "128GB", ""),
    duplicate_product("P-2601", "EAR-TWS-A1", "完全ワイヤレスイヤホン AirBuds A1", "ノイズ低減マイク搭載の完全ワイヤレスイヤホン。通勤、会議、音楽再生向け。", "4570011002601", "SonicArc", "AirBuds", "オーディオ > イヤホン", "TWS earphone", "6980", "M", "ブラック"),
    duplicate_product("P-2602", "SPK-BT-CUBE", "Bluetoothスピーカー Cube Mini", "小型Bluetoothスピーカー。IPX5相当の生活防水、連続再生10時間。", "4570011002602", "SonicArc", "Cube", "オーディオ > スピーカー", "Bluetooth speaker", "4580", "小型", "ブルー"),
    duplicate_product("P-3001", "THERMO-IR-01", "非接触赤外線温度計", "額や表面温度をすばやく測定できる非接触タイプの赤外線温度計。", "4570011003001", "MediCore", "MediCore", "ヘルスケア > 温度計", "Infrared thermometer", "3980", "ハンディ", "ホワイト"),
    duplicate_product("P-3601", "LED-DESK-LAMP", "LEDデスクライト 調光タイプ", "学習机や在宅勤務に使えるLEDデスクライト。5段階調光、USB給電対応。", "4570011003601", "LumaDesk", "LumaDesk", "照明 > デスクライト", "LED desk lamp", "3280", "卓上", "ホワイト"),
    duplicate_product("P-4101", "MUG-CER-350-WH", "セラミックマグカップ 350ml ホワイト", "電子レンジ対応のセラミックマグ。オフィスや家庭で使いやすい350mlサイズ。", "4570011004101", "TableNote", "TableNote", "キッチン用品 > 食器", "Mug cup", "980", "350ml", "ホワイト"),
    duplicate_product("P-4102", "PAN-FRY-26", "フッ素加工フライパン 26cm", "IHとガス火に対応した26cmフライパン。軽量で扱いやすい深型タイプ。", "4570011004102", "TableNote", "CookEase", "キッチン用品 > フライパン", "Frying pan", "2580", "26cm", "ブラック"),
    duplicate_product("P-4401", "DET-LIQ-500", "洗濯洗剤 本体 500ml", "衣類用液体洗剤の本体ボトル。フローラルの香り、500ml。", "4901330504250", "CleanLife", "CleanLife", "日用品 > 洗剤", "Laundry detergent", "398", "500ml", ""),
    duplicate_product("P-4402", "DET-REFILL-500", "洗濯洗剤 詰替 500ml", "衣類用液体洗剤の詰め替えパック。フローラルの香り、500ml。", "4901330504267", "CleanLife", "CleanLife", "日用品 > 洗剤", "Laundry refill", "328", "500ml", ""),
    duplicate_product("P-4501", "SHM-MOIST-480", "モイストシャンプー 480ml", "しっとり仕上げのヘアケアシャンプー。ポンプボトル、480ml。", "4570011004501", "PureLeaf", "PureLeaf", "日用品 > ヘアケア", "Shampoo", "780", "480ml", ""),
    duplicate_product("P-4502", "TOOTH-MINT-130", "薬用ハミガキ ミント 130g", "虫歯予防と口臭ケアに使えるミント風味の薬用歯みがき。", "4570011004502", "PureLeaf", "PureLeaf", "日用品 > オーラルケア", "Toothpaste", "348", "130g", ""),
    duplicate_product("P-4701", "INK-BK-XL", "プリンターインク ブラック XL", "家庭用インクジェットプリンター向け大容量ブラックインクカートリッジ。", "4570011004701", "PrintWell", "PrintWell", "プリンター用品 > インク", "Ink cartridge", "1680", "XL", "ブラック"),
    duplicate_product("P-4702", "LABEL-12-WH", "ラベルライター用テープ 12mm 白", "ラベルライター用の白色テープ。ファイル整理、備品管理、棚ラベル作成に対応。", "4570011004702", "PrintWell", "PrintWell", "文具 > ラベルテープ", "Label tape", "980", "12mm", "白"),
    duplicate_product("P-5201", "BAG-LAP-14-GR", "14インチPCスリーブ グレー", "14インチまでのノートPCを収納できる薄型スリーブケース。撥水生地を採用。", "4570011005201", "CarryWorks", "CarryWorks", "バッグ > PCケース", "PC sleeve", "2480", "14インチ", "グレー"),
    duplicate_product("P-5202", "BACKPACK-18-BK", "ビジネスバックパック 18L ブラック", "ノートPC収納ポケット付きの18Lビジネスリュック。通勤と出張向け。", "4570011005202", "CarryWorks", "CarryWorks", "バッグ > リュック", "Business backpack", "6980", "18L", "ブラック"),
    duplicate_product("P-6101", "BAT-AA-20", "アルカリ乾電池 単3 20本パック", "リモコン、時計、玩具などに使える単3形アルカリ乾電池の20本入り。", "4570011006101", "VoltHouse", "VoltHouse", "電池 > 乾電池", "AA battery", "980", "20本", ""),
]


DUPLICATE_DISPLAY_ORDER = [
    "P-1001", "P-1402", "P-5001", "P-2101", "P-2301", "P-2401", "P-4101", "P-2601",
    "P-1048", "P-2110", "P-3301", "P-3001", "P-4401", "P-1204", "P-4701", "P-2302",
    "P-5028", "P-5201", "P-2120", "P-4501", "P-3601", "P-2402", "P-4102", "P-2602",
    "P-4402", "P-3312", "P-4702", "P-5202", "P-4502", "P-6101",
]


def duplicate_display_products() -> list[dict[str, Any]]:
    keys = ("product_id", "sku", "product_name", "jan_code", "maker", "brand", "product_category", "size", "color", "price")
    products = {product["product_id"]: product for product in DUPLICATE_SAMPLE_PRODUCTS}
    ordered = [products[product_id] for product_id in DUPLICATE_DISPLAY_ORDER if product_id in products]
    ordered.extend(product for product in DUPLICATE_SAMPLE_PRODUCTS if product["product_id"] not in DUPLICATE_DISPLAY_ORDER)
    return [{key: product.get(key, "") for key in keys} for product in ordered]


def normalize_duplicate_text(value: Any) -> str:
    text = unicodedata.normalize("NFKC", str(value or "")).lower()
    text = re.sub(r"[\s　_/・\-]+", "", text)
    return text


def normalize_duplicate_color(value: Any) -> str:
    text = normalize_duplicate_text(value)
    aliases = {
        "白": "white",
        "ホワイト": "white",
        "white": "white",
        "黒": "black",
        "ブラック": "black",
        "black": "black",
    }
    return aliases.get(text, text)


def normalize_duplicate_size(value: Any) -> str:
    text = unicodedata.normalize("NFKC", str(value or "")).lower()
    text = text.replace("メートル", "m").replace("×", "x")
    numbers = re.findall(r"\d+(?:\.\d+)?", text)
    if numbers:
        return "x".join(numbers)
    return re.sub(r"[\s　_/・\-]+", "", text)


def duplicate_package_form(product: dict[str, Any]) -> str:
    text = normalize_duplicate_text(f"{product.get('product_name', '')} {product.get('product_description', '')}")
    if "詰替" in text or "詰め替え" in text or "refill" in text:
        return "詰替"
    if "本体" in text or "ボトル" in text:
        return "本体"
    return ""


def duplicate_semantic_text(product: dict[str, Any]) -> str:
    fields = ["product_name", "product_description", "maker", "brand", "product_category", "maker_category", "size", "color"]
    return " ".join(str(product.get(field, "") or "") for field in fields)


DUPLICATE_SEMANTIC_HIGHLIGHTS = {
    frozenset(("P-5001", "P-5028")): [
        {
            "field": "充電方式",
            "left_value": "USB-C PD 65W",
            "right_value": "USB Type-C PD 65W",
            "reason": "表記は違いますが、どちらも同じ出力帯のUSB-C急速充電器です。",
        },
        {
            "field": "構造/特徴",
            "left_value": "GaN急速充電器",
            "right_value": "GaN電源アダプタ",
            "reason": "GaN採用の小型高出力アダプタという意味が一致しています。",
        },
        {
            "field": "利用シーン",
            "left_value": "ノートPC・タブレット・スマートフォン充電",
            "right_value": "PC充電・スマホ急速充電",
            "reason": "対象機器と用途がほぼ同じです。",
        },
    ],
    frozenset(("P-3301", "P-3312")): [
        {
            "field": "測定対象",
            "left_value": "温度と湿度を記録",
            "right_value": "温度湿度センサー",
            "reason": "名称は違いますが、測る対象が同じです。",
        },
        {
            "field": "接続/取得方法",
            "left_value": "Bluetooth対応・専用アプリで確認",
            "right_value": "Bluetoothで温湿度ログを取得",
            "reason": "スマホ連携で環境データを確認する使い方が一致しています。",
        },
        {
            "field": "サイズ",
            "left_value": "68mm x 68mm x 22mm",
            "right_value": "68 x 68 x 22mm",
            "reason": "単位表記だけが違い、寸法は同じです。",
        },
    ],
}


DUPLICATE_VECTOR_MODEL_ID = os.getenv("PRODUCT_DUPLICATE_EMBED_MODEL_ID", "cohere.embed-v4.0")
DUPLICATE_VECTOR_ENABLED = os.getenv("PRODUCT_DUPLICATE_OCI_EMBED", "1").strip().lower() not in ("0", "false", "no", "off")
DUPLICATE_LLM_ENABLED = os.getenv("PRODUCT_DUPLICATE_GENAI", "1").strip().lower() not in ("0", "false", "no", "off")
DUPLICATE_LLM_MODEL_KEY = os.getenv("PRODUCT_DUPLICATE_LLM_MODEL", "grok-4-3")


def duplicate_semantic_highlights(left: dict[str, Any], right: dict[str, Any]) -> list[dict[str, str]]:
    pair_key = frozenset((left["product_id"], right["product_id"]))
    if pair_key in DUPLICATE_SEMANTIC_HIGHLIGHTS:
        return DUPLICATE_SEMANTIC_HIGHLIGHTS[pair_key]
    highlights: list[dict[str, str]] = []
    if normalize_duplicate_size(left.get("size")) == normalize_duplicate_size(right.get("size")):
        highlights.append({
            "field": "サイズ/仕様",
            "left_value": str(left.get("size") or "-"),
            "right_value": str(right.get("size") or "-"),
            "reason": "表記差はありますが仕様値が近いです。",
        })
    if normalize_duplicate_text(left.get("maker"))[:6] == normalize_duplicate_text(right.get("maker"))[:6]:
        highlights.append({
            "field": "メーカー",
            "left_value": str(left.get("maker") or "-"),
            "right_value": str(right.get("maker") or "-"),
            "reason": "メーカー表記が近いです。",
        })
    highlights.append({
        "field": "説明文",
        "left_value": str(left.get("product_description") or "-")[:42],
        "right_value": str(right.get("product_description") or "-")[:42],
        "reason": "説明文に含まれる用途や特徴が近いです。",
    })
    return highlights[:3]


def oci_embed_products(texts: list[str]) -> list[list[float]]:
    if oci is None:
        raise RuntimeError("OCI SDK is unavailable")
    client = oci.generative_ai_inference.GenerativeAiInferenceClient(
        service_endpoint=ENDPOINT_EMBED,
        timeout=(10, 60),
        **oci_sdk_auth_kwargs(),
    )
    details = oci.generative_ai_inference.models.EmbedTextDetails(
        inputs=[text[:4000] for text in texts],
        serving_mode=oci.generative_ai_inference.models.OnDemandServingMode(model_id=DUPLICATE_VECTOR_MODEL_ID),
        compartment_id=COMPARTMENT_ID,
        input_type="SEARCH_DOCUMENT",
    )
    response = client.embed_text(details)
    return response.data.embeddings


def dense_cosine(left: list[float], right: list[float]) -> float:
    dot = sum(a * b for a, b in zip(left, right))
    left_norm = math.sqrt(sum(a * a for a in left)) or 1.0
    right_norm = math.sqrt(sum(b * b for b in right)) or 1.0
    return dot / (left_norm * right_norm)


def duplicate_vectors(products: list[dict[str, Any]]) -> tuple[list[Any], dict[str, Any]]:
    texts = [duplicate_semantic_text(product) for product in products]
    if not DUPLICATE_VECTOR_ENABLED:
        raise RuntimeError("OCI Cohere Embed v4 is disabled. PRODUCT_DUPLICATE_OCI_EMBED must be enabled for this demo.")
    return oci_embed_products(texts), {
        "status": "success",
        "engine": "OCI Generative AI Cohere Embed v4 + cosine similarity",
        "model_id": DUPLICATE_VECTOR_MODEL_ID,
        "endpoint": ENDPOINT_EMBED,
        "source": "oci",
    }


def duplicate_vector_score(left: Any, right: Any) -> float:
    if isinstance(left, dict) and isinstance(right, dict):
        return sparse_cosine(left, right)
    return dense_cosine(left, right)


def normalize_duplicate_llm_highlights(items: Any, left: dict[str, Any], right: dict[str, Any]) -> list[dict[str, str]]:
    if not isinstance(items, list):
        return duplicate_semantic_highlights(left, right)
    highlights: list[dict[str, str]] = []
    for item in items[:4]:
        if not isinstance(item, dict):
            continue
        highlights.append({
            "field": str(item.get("field") or item.get("field_name") or "近い項目").strip()[:40],
            "left_value": str(item.get("left_value") or item.get("left") or "-").strip()[:120],
            "right_value": str(item.get("right_value") or item.get("right") or "-").strip()[:120],
            "reason": str(item.get("reason") or "意味的に近い値です。").strip()[:180],
        })
    return highlights or duplicate_semantic_highlights(left, right)


def generate_duplicate_grok_analysis(left: dict[str, Any], right: dict[str, Any], score: float, decision: dict[str, Any]) -> dict[str, Any]:
    if not DUPLICATE_LLM_ENABLED:
        raise RuntimeError("Grok 4.3 analysis is disabled. PRODUCT_DUPLICATE_GENAI must be enabled for this demo.")
    if ChatOCIGenAI is None or HumanMessage is None:
        raise RuntimeError("ChatOCIGenAI is unavailable; cannot run Grok 4.3 analysis.")
    selected_model = resolve_genai_model(DUPLICATE_LLM_MODEL_KEY)
    prompt_payload = {
        "vector_model": DUPLICATE_VECTOR_MODEL_ID,
        "vector_similarity": round(score, 4),
        "candidate_action": decision.get("action"),
        "candidate_reasons": decision.get("reasons", []),
        "left_product": {key: left.get(key, "") for key in ("product_id", "sku", "product_name", "product_description", "jan_code", "maker", "brand", "product_category", "maker_category", "size", "color", "price")},
        "right_product": {key: right.get(key, "") for key in ("product_id", "sku", "product_name", "product_description", "jan_code", "maker", "brand", "product_category", "maker_category", "size", "color", "price")},
    }
    prompt = f"""
あなたは商品マスタ統合レビューのAIです。OCI Cohere Embed v4で意味的に近いと検出された2商品について、レビュー担当者が一目で理解できる説明をJSONだけで返してください。

目的:
- JANやSKUの完全一致では拾いにくい重複/類似登録候補を説明する。
- どの項目が意味的に近いかを、項目名・左の商品値・右の商品値・短い理由で示す。
- 断定しすぎず、統合候補としてレビューすべき観点を示す。

制約:
- 入力にない事実は足さない。
- semantic_highlightsは最大4件。
- fieldは「充電方式」「測定対象」「接続/取得方法」「サイズ」「用途」など、ビジネス担当者に分かる日本語にする。
- left_value/right_valueは入力値を短く要約してよいが、意味を変えない。
- JSON以外の文章は返さない。

返却JSON:
{{
  "summary": "この2商品がなぜ候補なのかを1文で",
  "recommendation": "統合候補|要確認|別SKU維持",
  "semantic_highlights": [
    {{
      "field": "近い項目名",
      "left_value": "左商品の値",
      "right_value": "右商品の値",
      "reason": "なぜ意味的に近いか"
    }}
  ]
}}

入力:
{json.dumps(prompt_payload, ensure_ascii=False, indent=2)}
""".strip()
    try:
        model_kwargs = {
            "temperature": 0,
            "max_tokens": selected_model.get("max_output_tokens", 1400),
        }
        if selected_model.get("max_tokens_param") == "max_completion_tokens":
            model_kwargs = {"temperature": 0, "max_completion_tokens": selected_model.get("max_output_tokens", 1400)}
        if selected_model.get("supports_temperature") is False:
            model_kwargs.pop("temperature", None)
        llm = ChatOCIGenAI(
            model_id=selected_model["model_id"],
            service_endpoint=selected_model["endpoint"],
            compartment_id=COMPARTMENT_ID,
            model_kwargs=model_kwargs,
            **OCI_CHAT_AUTH,
        )
        raw_text = response_text(llm.invoke([HumanMessage(content=prompt)]))
        parsed = parse_json_response(raw_text)
        return {
            "status": "success",
            "analysis_model_key": selected_model["key"],
            "analysis_model_label": selected_model["label"],
            "analysis_model_id": selected_model["model_id"],
            "semantic_highlights": normalize_duplicate_llm_highlights(parsed.get("semantic_highlights"), left, right),
            "summary": str(parsed.get("summary") or "意味的に近い商品候補です。").strip()[:260],
            "recommendation": str(parsed.get("recommendation") or decision.get("action") or "統合候補").strip()[:40],
        }
    except Exception as exc:
        raise RuntimeError(f"Grok 4.3 analysis failed: {exc}") from exc


def hashed_text_vector(text: str, dims: int = 384) -> dict[int, float]:
    normalized = unicodedata.normalize("NFKC", text).lower()
    words = re.findall(r"[a-z0-9]+|[ぁ-んァ-ヶー一-龠]+", normalized)
    tokens: list[str] = []
    for word in words:
        tokens.append(word)
        compact = re.sub(r"\s+", "", word)
        for n in (2, 3):
            if len(compact) >= n:
                tokens.extend(compact[i:i + n] for i in range(len(compact) - n + 1))
    vector: dict[int, float] = defaultdict(float)
    for token in tokens:
        digest = blake2b(token.encode("utf-8"), digest_size=8).digest()
        bucket = int.from_bytes(digest, "big") % dims
        vector[bucket] += 1.0
    norm = math.sqrt(sum(value * value for value in vector.values())) or 1.0
    return {idx: value / norm for idx, value in vector.items()}


def sparse_cosine(left: dict[int, float], right: dict[int, float]) -> float:
    if len(left) > len(right):
        left, right = right, left
    return sum(value * right.get(idx, 0.0) for idx, value in left.items())


def duplicate_pair_decision(left: dict[str, Any], right: dict[str, Any], score: float) -> dict[str, Any]:
    same_jan = bool(left.get("jan_code")) and left.get("jan_code") == right.get("jan_code")
    same_maker = normalize_duplicate_text(left.get("maker"))[:6] == normalize_duplicate_text(right.get("maker"))[:6]
    same_size = normalize_duplicate_size(left.get("size")) == normalize_duplicate_size(right.get("size"))
    same_color = normalize_duplicate_color(left.get("color")) == normalize_duplicate_color(right.get("color"))
    left_form = duplicate_package_form(left)
    right_form = duplicate_package_form(right)
    name_similarity = SequenceMatcher(None, normalize_duplicate_text(left.get("product_name")), normalize_duplicate_text(right.get("product_name"))).ratio()
    reasons: list[str] = [f"商品情報ベクトル類似度 {score:.3f}"]
    blockers: list[str] = []
    if same_jan:
        reasons.append("JANが一致")
    else:
        reasons.append("JANは一致していないため、完全一致ルールでは拾いにくい")
    if left.get("sku") and right.get("sku") and normalize_duplicate_text(left.get("sku")) != normalize_duplicate_text(right.get("sku")):
        reasons.append("SKU/型番は異なるが、説明文と仕様の意味が近い")
    if name_similarity >= 0.72:
        reasons.append("商品名の表記ゆれが小さい")
    if same_maker:
        reasons.append("メーカー表記が近い")
    if not same_color and left.get("color") and right.get("color"):
        blockers.append(f"カラー差分: {left.get('color')} / {right.get('color')}")
    if not same_size and left.get("size") and right.get("size"):
        blockers.append(f"サイズ/容量差分: {left.get('size')} / {right.get('size')}")
    if left_form and right_form and left_form != right_form:
        blockers.append(f"販売形態差分: {left_form} / {right_form}")
    if same_jan and not blockers:
        action = "統合推奨"
        severity = "merge"
    elif same_jan or (score >= 0.70 and same_maker and not blockers):
        action = "統合候補"
        severity = "review"
    elif score >= 0.66 and blockers:
        action = "別SKU維持"
        severity = "variant"
    else:
        action = "要確認"
        severity = "review"
    return {
        "action": action,
        "severity": severity,
        "reasons": reasons,
        "blockers": blockers,
        "semantic_highlights": duplicate_semantic_highlights(left, right),
        "name_similarity": round(name_similarity, 3),
    }


def run_duplicate_vector_scan() -> dict[str, Any]:
    products = DUPLICATE_SAMPLE_PRODUCTS
    vectors, vector_status = duplicate_vectors(products)
    pairs: list[dict[str, Any]] = []
    compared_pair_count = 0
    for i, left in enumerate(products):
        for j in range(i + 1, len(products)):
            compared_pair_count += 1
            right = products[j]
            score = duplicate_vector_score(vectors[i], vectors[j])
            same_jan = bool(left.get("jan_code")) and left.get("jan_code") == right.get("jan_code")
            if score < 0.70 and not same_jan:
                continue
            decision = duplicate_pair_decision(left, right, score)
            if decision["severity"] == "variant":
                continue
            if score < 0.70 and not same_jan:
                continue
            analysis = generate_duplicate_grok_analysis(left, right, score, decision)
            pairs.append({
                "pair_id": f"{left['product_id']}__{right['product_id']}",
                "product_ids": [left["product_id"], right["product_id"]],
                "left": left["product_id"],
                "right": right["product_id"],
                "vector_score": round(score, 3),
                **decision,
                "semantic_highlights": analysis.get("semantic_highlights", decision.get("semantic_highlights", [])),
                "llm_summary": analysis.get("summary", ""),
                "llm_recommendation": analysis.get("recommendation", decision.get("action")),
                "analysis_status": analysis.get("status"),
                "analysis_model_label": analysis.get("analysis_model_label"),
                "analysis_model_id": analysis.get("analysis_model_id"),
                "analysis_message": analysis.get("message"),
            })
    pairs.sort(key=lambda item: ({"merge": 0, "review": 1, "variant": 2}.get(item["severity"], 9), -item["vector_score"]))
    parent: dict[str, str] = {product["product_id"]: product["product_id"] for product in products}

    def find(value: str) -> str:
        while parent[value] != value:
            parent[value] = parent[parent[value]]
            value = parent[value]
        return value

    def union(left: str, right: str) -> None:
        left_root, right_root = find(left), find(right)
        if left_root != right_root:
            parent[right_root] = left_root

    for pair in pairs:
        union(pair["left"], pair["right"])
    grouped: dict[str, list[str]] = defaultdict(list)
    for product in products:
        grouped[find(product["product_id"])].append(product["product_id"])
    groups = []
    for idx, ids in enumerate([ids for ids in grouped.values() if len(ids) > 1], start=1):
        group_pairs = [pair for pair in pairs if pair["left"] in ids and pair["right"] in ids]
        top_pair = group_pairs[0]
        groups.append({
            "group_id": f"G{idx}",
            "product_ids": ids,
            "top_pair_id": top_pair["pair_id"],
            "max_vector_score": max(pair["vector_score"] for pair in group_pairs),
            "action": top_pair["action"],
            "severity": top_pair["severity"],
            "summary": " / ".join(products_by_id[pid]["product_name"] for pid in ids[:3]),
            "pairs": group_pairs,
        })
    summary = {
        "product_count": len(products),
        "candidate_group_count": len(groups),
        "pair_count": len(pairs),
        "compared_pair_count": compared_pair_count,
        "engine": vector_status["engine"],
        "vector_status": vector_status.get("status"),
        "vector_model": vector_status.get("model_id"),
        "vector_source": vector_status.get("source"),
        "vector_message": vector_status.get("message"),
        "analysis_model": GENAI_MODEL_BY_KEY.get(DUPLICATE_LLM_MODEL_KEY, {}).get("label", "Grok 4.3"),
        "analysis_model_id": GENAI_MODEL_BY_KEY.get(DUPLICATE_LLM_MODEL_KEY, {}).get("model_id", "xai.grok-4.3"),
        "merge_count": sum(1 for group in groups if group["severity"] == "merge"),
        "review_count": sum(1 for group in groups if group["severity"] == "review"),
        "variant_count": sum(1 for group in groups if group["severity"] == "variant"),
    }
    return {
        "status": "success",
        "products": duplicate_display_products(),
        "groups": groups,
        "pairs": pairs,
        "summary": summary,
    }


products_by_id = {product["product_id"]: product for product in DUPLICATE_SAMPLE_PRODUCTS}


@app.get("/")
def index() -> str:
    preload_standard_fields("index")
    return render_template("product_mapping_demo.html", initial_demo="jan")


@app.get("/<demo_name>")
def demo_page(demo_name: str) -> str:
    demo = (demo_name or "").strip().lower()
    demo_aliases = {
        "jan": "jan",
        "enrichment": "jan",
        "mapping": "mapping",
        "quality": "quality",
        "duplicate": "duplicate",
        "duplicates": "duplicate",
    }
    if demo not in demo_aliases:
        abort(404)
    preload_standard_fields(f"demo:{demo_aliases[demo]}")
    return render_template("product_mapping_demo.html", initial_demo=demo_aliases[demo])


@app.get("/fields-view")
def fields_view() -> str:
    preload_standard_fields("fields_view")
    return render_template("product_mapping_fields.html")


@app.get("/api/fields")
def api_fields() -> Response:
    fields, status = load_standard_fields()
    return jsonify({"status": "success", "dictionary": status, "fields": fields})


@app.post("/api/preload-fields")
def api_preload_fields() -> Response:
    payload = preload_standard_fields("api")
    payload["cache"] = field_cache_status()
    return jsonify(payload)


@app.get("/api/field-cache-status")
def api_field_cache_status() -> Response:
    return jsonify({"status": "success", "cache": field_cache_status()})


@app.get("/api/models")
def api_models() -> Response:
    return jsonify({
        "status": "success",
        "default_model_key": DEFAULT_GENAI_MODEL_KEY,
        "models": public_model_options(),
    })


@app.get("/api/demo/<name>")
def api_demo(name: str) -> Response:
    try:
        table = source_table_from_sample(name)
        return jsonify(analyze_source_table(table, request.args.get("model")))
    except Exception as exc:
        return jsonify({"status": "error", "message": str(exc)}), 400


@app.post("/api/analyze")
def api_analyze() -> Response:
    upload = request.files.get("file")
    if not upload:
        return jsonify({"status": "error", "message": "file is required"}), 400
    try:
        table = read_table_from_upload(upload.read(), upload.filename or "upload.csv")
        return jsonify(analyze_source_table(table, request.form.get("model")))
    except Exception as exc:
        return jsonify({"status": "error", "message": str(exc)}), 400


@app.get("/api/quality-sample")
def api_quality_sample() -> Response:
    return jsonify({"status": "success", "record": QUALITY_SAMPLE_RECORD})


@app.post("/api/quality-check")
def api_quality_check() -> Response:
    data = request.get_json(silent=True) or {}
    record = data.get("record") if isinstance(data.get("record"), dict) else data
    try:
        return jsonify(analyze_product_quality(record, data.get("model")))
    except Exception as exc:
        return jsonify({"status": "error", "message": str(exc)}), 400


@app.get("/api/duplicate-products/sample")
def api_duplicate_products_sample() -> Response:
    return jsonify({
        "status": "success",
        "products": duplicate_display_products(),
        "groups": [],
        "pairs": [],
        "summary": {
            "product_count": len(DUPLICATE_SAMPLE_PRODUCTS),
            "candidate_group_count": 0,
            "pair_count": 0,
            "merge_count": 0,
            "review_count": 0,
            "variant_count": 0,
            "engine": "Local hashed text vectors + cosine similarity",
        },
    })


@app.post("/api/duplicate-products/scan")
def api_duplicate_products_scan() -> Response:
    try:
        return jsonify(run_duplicate_vector_scan())
    except Exception as exc:
        return jsonify({
            "status": "error",
            "error_type": "connection_error",
            "message": str(exc),
            "vector_model": DUPLICATE_VECTOR_MODEL_ID,
            "analysis_model": GENAI_MODEL_BY_KEY.get(DUPLICATE_LLM_MODEL_KEY, {}).get("label", "Grok 4.3"),
            "analysis_model_id": GENAI_MODEL_BY_KEY.get(DUPLICATE_LLM_MODEL_KEY, {}).get("model_id", "xai.grok-4.3"),
        }), 503


@app.get("/api/product-search/search")
def api_product_search() -> Response:
    if search_product is None or normalize_jan is None:
        return jsonify({"error": "統合デモの商品情報補完機能を読み込めませんでした。"}), 500
    try:
        payload = search_product(request.args.get("jan", DEFAULT_JAN))
        return Response(
            json.dumps(payload, ensure_ascii=False, indent=2),
            mimetype="application/json",
            headers={"Cache-Control": "no-store"},
        )
    except Exception as exc:
        return jsonify({"error": str(exc), "genai_used": False}), 500


@app.post("/api/product-search/ai-enrich")
def api_product_search_ai_enrich() -> Response:
    required = [normalize_jan, candidate_from_dict, evidence_from_dict, generate_ai_enrichment, product_patch_from_ai]
    if any(func is None for func in required):
        return jsonify({"error": "統合デモのAI補完機能を読み込めませんでした。"}), 500
    data = request.get_json(silent=True) or {}
    try:
        jan = normalize_jan(str(data.get("jan") or DEFAULT_JAN))
        candidates = [
            candidate_from_dict(item)
            for item in data.get("candidates", [])
            if isinstance(item, dict)
        ]
        web_evidence = [
            evidence_from_dict(item)
            for item in data.get("web_evidence", [])
            if isinstance(item, dict)
        ]
        product = data.get("product") if isinstance(data.get("product"), dict) else {}
        ai_enrichment = generate_ai_enrichment(jan, candidates, web_evidence)
        product_patch = product_patch_from_ai(product, ai_enrichment)
        if ai_enrichment.get("status") == "ok":
            status_item = SourceStatus("OCI Generative AI", "ok", f"{CHAT_MODEL_ID}で補完候補を生成")
        elif ai_enrichment.get("status") == "error":
            status_item = SourceStatus("OCI Generative AI", "bad", ai_enrichment.get("error", "補完失敗"))
        else:
            status_item = SourceStatus("OCI Generative AI", "warn", ai_enrichment.get("message", "補完スキップ"))
        return Response(
            json.dumps(
                {
                    "jan": jan,
                    "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
                    "genai_used": ai_enrichment.get("status") == "ok",
                    "ai_enrichment": ai_enrichment,
                    "product_patch": product_patch,
                    "source_status": [status_item.__dict__],
                },
                ensure_ascii=False,
                indent=2,
            ),
            mimetype="application/json",
            headers={"Cache-Control": "no-store"},
        )
    except Exception as exc:
        return jsonify({"error": str(exc), "genai_used": False}), 500


@app.get("/api/product-search/enrich")
def api_product_search_enrich() -> Response:
    if enrich_product is None:
        return jsonify({"error": "統合デモの商品情報補完機能を読み込めませんでした。"}), 500
    try:
        payload = enrich_product(request.args.get("jan", DEFAULT_JAN))
        return Response(
            json.dumps(payload, ensure_ascii=False, indent=2),
            mimetype="application/json",
            headers={"Cache-Control": "no-store"},
        )
    except Exception as exc:
        return jsonify({"error": str(exc), "genai_used": False}), 500


if __name__ == "__main__":
    preload_standard_fields("startup")
    bind_host = os.getenv("PRODUCT_MASTER_DEMO_HOST", "0.0.0.0")
    base_url = f"http://127.0.0.1:{DEFAULT_PORT}"
    external_url = public_demo_url(DEFAULT_PORT)
    print("Product master AI demo URLs:")
    print(f"  Home: {base_url}/")
    if external_url:
        print(f"  Public: {external_url}/")
    print(f"  1. Public info enrichment: {base_url}/jan")
    print(f"  2. Supplier data mapping: {base_url}/mapping")
    print(f"  3. Quality anomaly detection: {base_url}/quality")
    print(f"  4. Duplicate product detection: {base_url}/duplicate")
    app.run(debug=True, host=bind_host, port=DEFAULT_PORT)
