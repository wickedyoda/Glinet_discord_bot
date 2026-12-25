"""Static HTML shell for the web admin interface.

The template and CSS/JS live in their own module so `_render_layout` in
web_admin.py stays focused on navigation, permissions, and context injection.
"""

from __future__ import annotations

LAYOUT_TEMPLATE = r"""
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <meta name="csrf-token" content="{{ csrf_token }}" />
  <title>{{ title }} | {{ title_suffix }}</title>
  <link rel="icon" type="image/png" href="{{ url_for('liveness.favicon') }}" />
  <link rel="apple-touch-icon" href="{{ url_for('liveness.favicon') }}" />
  <style>
    * { box-sizing: border-box; }
    html { -webkit-text-size-adjust: 100%; }
    :root {
      --bg: #0a0a0a;
      --bg-grad-a: #101010;
      --bg-grad-b: #141923;
      --fg: #e7edf7;
      --muted: #94a3b8;
      --card: #12161d;
      --border: #243047;
      --header: #06070a;
      --link: #7cc4ff;
      --btn-bg: #2563eb;
      --btn-secondary: #374151;
      --btn-danger: #dc2626;
      --flash-err-bg: #3b1318;
      --flash-err-fg: #fecaca;
      --flash-ok-bg: #102c1c;
      --flash-ok-fg: #bbf7d0;
      --input-bg: #0f141d;
      --input-fg: #e7edf7;
    }
    body[data-theme="light"] {
      --bg: #eef3fb;
      --bg-grad-a: #eef3fb;
      --bg-grad-b: #f8fbff;
      --fg: #1e293b;
      --muted: #64748b;
      --card: #ffffff;
      --border: #d6dee9;
      --header: #ffffff;
      --link: #1d4ed8;
      --btn-bg: #2563eb;
      --btn-secondary: #475569;
      --btn-danger: #dc2626;
      --flash-err-bg: #fee2e2;
      --flash-err-fg: #991b1b;
      --flash-ok-bg: #dcfce7;
      --flash-ok-fg: #166534;
      --input-bg: #ffffff;
      --input-fg: #1e293b;
    }
    body[data-theme="forest"] {
      --bg: #0b1511;
      --bg-grad-a: #102018;
      --bg-grad-b: #183329;
      --fg: #ecfdf5;
      --muted: #9ec7b2;
      --card: #11211a;
      --border: #24503d;
      --header: #09110d;
      --link: #86efac;
      --btn-bg: #15803d;
      --btn-secondary: #365346;
      --btn-danger: #b91c1c;
      --flash-err-bg: #3f1717;
      --flash-err-fg: #fecaca;
      --flash-ok-bg: #103522;
      --flash-ok-fg: #bbf7d0;
      --input-bg: #0f1a15;
      --input-fg: #ecfdf5;
    }
    body[data-theme="ember"] {
      --bg: #1a1010;
      --bg-grad-a: #241414;
      --bg-grad-b: #48221a;
      --fg: #fff4ec;
      --muted: #e4b8a0;
      --card: #241616;
      --border: #5c342b;
      --header: #140b0b;
      --link: #fdba74;
      --btn-bg: #ea580c;
      --btn-secondary: #6b463f;
      --btn-danger: #dc2626;
      --flash-err-bg: #491b1b;
      --flash-err-fg: #fecaca;
      --flash-ok-bg: #3a2411;
      --flash-ok-fg: #fde68a;
      --input-bg: #1d1111;
      --input-fg: #fff4ec;
    }
    body[data-theme="ice"] {
      --bg: #eef6fb;
      --bg-grad-a: #eef6fb;
      --bg-grad-b: #dbeafe;
      --fg: #102132;
      --muted: #4b6b84;
      --card: #f9fcff;
      --border: #bfd5e8;
      --header: #e9f4fb;
      --link: #0369a1;
      --btn-bg: #0284c7;
      --btn-secondary: #5b7a90;
      --btn-danger: #dc2626;
      --flash-err-bg: #fee2e2;
      --flash-err-fg: #991b1b;
      --flash-ok-bg: #d1fae5;
      --flash-ok-fg: #065f46;
      --input-bg: #ffffff;
      --input-fg: #102132;
    }
    body {
      font-family: "Trebuchet MS", "Lucida Sans", "Segoe UI", sans-serif;
      margin: 0;
      color: var(--fg);
      background:
        radial-gradient(1100px 450px at 20% -20%, var(--bg-grad-b), transparent 55%),
        radial-gradient(900px 360px at 100% 0%, #10213d, transparent 50%),
        var(--bg);
    }
    a { color: var(--link); }
    header {
      background: var(--header);
      border-bottom: 1px solid var(--border);
      color: var(--fg);
      padding: 12px 18px;
      display: flex;
      flex-direction: column;
      align-items: stretch;
      gap: 14px;
      position: sticky;
      top: 0;
      z-index: 10;
    }
    .header-toprow { display: flex; align-items: center; justify-content: space-between; gap: 14px; }
    .header-brand { min-width: 170px; }
    .header-brand strong { display: block; }
    .header-version {
      display: inline-block;
      margin-top: 4px;
      font-size: 0.82rem;
      color: var(--muted);
      letter-spacing: 0.02em;
    }
    .header-tools { display: flex; align-items: center; gap: 12px; margin-left: auto; }
    .header-right { display: flex; align-items: center; gap: 14px; flex-wrap: wrap; justify-content: center; }
    .desktop-nav { display: flex; }
    .mobile-quickbar { display: none; }
    .nav-controls { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; justify-content: center; }
    .nav-controls a { text-decoration: none; }
    .current-user { color: var(--muted); font-size: 0.95rem; }
    .current-user-email { color: var(--muted); font-size: 0.85rem; }
    .header-chip {
      display: inline-flex;
      align-items: center;
      gap: 8px;
      min-height: 36px;
      padding: 7px 12px;
      border: 1px solid var(--border);
      border-radius: 999px;
      background: rgba(255, 255, 255, 0.03);
      color: var(--fg);
      font-size: 0.88rem;
      line-height: 1.2;
    }
    .header-chip strong {
      font-size: 0.78rem;
      letter-spacing: 0.08em;
      text-transform: uppercase;
      color: var(--muted);
    }
    .wrap { max-width: 1200px; margin: 22px auto; padding: 0 16px; }
    .card { background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 18px; margin-bottom: 16px; }
    .flash { padding: 10px 12px; border-radius: 8px; margin-bottom: 10px; border: 1px solid var(--border); }
    .flash.error { background: var(--flash-err-bg); color: var(--flash-err-fg); }
    .flash.success { background: var(--flash-ok-bg); color: var(--flash-ok-fg); }
    table { width: 100%; border-collapse: collapse; }
    th, td { border-bottom: 1px solid var(--border); padding: 10px; text-align: left; vertical-align: top; }
    input[type=text], input[type=email], input[type=password], textarea, select {
      width: 100%;
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 8px;
      min-height: 44px;
      font-size: 16px;
      background: var(--input-bg);
      color: var(--input-fg);
    }
    textarea { min-height: 220px; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
    .btn {
      background: var(--btn-bg);
      border: 0;
      color: #fff;
      padding: 9px 14px;
      border-radius: 8px;
      cursor: pointer;
      text-decoration: none;
      display: inline-flex;
      align-items: center;
      justify-content: center;
      min-height: 44px;
    }
    .btn.secondary { background: var(--btn-secondary); }
    .btn.danger { background: var(--btn-danger); }
    .inline-form { display: inline-flex; margin-left: 0; }
    .grid { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; }
    .muted { color: var(--muted); font-size: 0.9rem; }
    .mono { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
    .theme-switch { display: inline-flex; border: 1px solid var(--border); border-radius: 10px; overflow: hidden; }
    .theme-btn {
      border: 0;
      background: transparent;
      color: var(--fg);
      padding: 7px 11px;
      cursor: pointer;
      font-weight: 700;
      letter-spacing: 0.02em;
    }
    .theme-btn.active { background: var(--btn-bg); color: #fff; }
    .nav-select {
      width: 280px;
      max-width: 70vw;
      min-width: 190px;
      padding: 7px 9px;
    }
    .mobile-nav { display: none; position: relative; }
    .mobile-nav summary {
      list-style: none;
      cursor: pointer;
      user-select: none;
      min-height: 44px;
      padding: 10px 14px;
      border-radius: 10px;
      background: var(--btn-bg);
      color: #fff;
      font-weight: 700;
      display: inline-flex;
      align-items: center;
      justify-content: center;
      gap: 8px;
      border: 0;
    }
    .mobile-nav summary::-webkit-details-marker { display: none; }
    .mobile-nav-panel {
      margin-top: 10px;
      padding: 14px;
      border: 1px solid var(--border);
      border-radius: 12px;
      background: var(--card);
      box-shadow: 0 16px 40px rgba(0, 0, 0, 0.2);
      display: grid;
      gap: 12px;
    }
    .mobile-user-block {
      display: grid;
      gap: 4px;
      padding-bottom: 8px;
      border-bottom: 1px solid var(--border);
    }
    .mobile-link-grid {
      display: grid;
      grid-template-columns: 1fr 1fr;
      gap: 10px;
    }
    .mobile-panel-section { display: grid; gap: 8px; }
    .mobile-panel-title {
      margin: 0;
      color: var(--muted);
      font-size: 0.76rem;
      font-weight: 700;
      letter-spacing: 0.08em;
      text-transform: uppercase;
    }
    .mobile-link-grid .btn,
    .mobile-nav-panel .btn,
    .mobile-nav-panel .inline-form,
    .mobile-nav-panel .inline-form .btn,
    .mobile-nav-panel .nav-select {
      width: 100%;
    }
    .sr-only {
      position: absolute;
      width: 1px;
      height: 1px;
      padding: 0;
      margin: -1px;
      overflow: hidden;
      clip: rect(0, 0, 0, 0);
      white-space: nowrap;
      border: 0;
    }
    .dash-grid { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 14px; }
    .dashboard-shell { display: grid; gap: 18px; }
    .dashboard-hero {
      display: grid;
      grid-template-columns: minmax(0, 1.7fr) minmax(280px, 1fr);
      gap: 16px;
      align-items: stretch;
    }
    .dashboard-hero-main,
    .dashboard-hero-side,
    .dashboard-section,
    .dash-card {
      position: relative;
      overflow: hidden;
    }
    .dashboard-hero-main::before,
    .dashboard-hero-side::before,
    .dash-card::before {
      content: "";
      position: absolute;
      inset: 0 auto auto 0;
      width: 100%;
      height: 3px;
      background: linear-gradient(90deg, var(--btn-bg), transparent 78%);
      opacity: 0.75;
      pointer-events: none;
    }
    .dashboard-hero-main h2,
    .dashboard-hero-side h3,
    .dashboard-section-head h3,
    .dash-card h3 {
      margin-top: 0;
    }
    .dashboard-hero-main p,
    .dashboard-hero-side p,
    .dash-card p {
      margin-top: 0;
    }
    .dashboard-hero-main {
      display: grid;
      gap: 14px;
      align-content: start;
      padding-top: 20px;
    }
    .dashboard-hero-lead {
      font-size: 1.02rem;
      line-height: 1.55;
      max-width: 58ch;
    }
    .dashboard-pill-row {
      display: flex;
      flex-wrap: wrap;
      gap: 10px;
    }
    .dashboard-pill {
      display: grid;
      gap: 2px;
      min-width: 132px;
      padding: 11px 13px;
      border-radius: 12px;
      border: 1px solid var(--border);
      background: rgba(255, 255, 255, 0.03);
    }
    .dashboard-pill strong {
      font-size: 0.74rem;
      letter-spacing: 0.08em;
      text-transform: uppercase;
      color: var(--muted);
    }
    .dashboard-pill span {
      font-size: 0.96rem;
      font-weight: 700;
      line-height: 1.3;
    }
    .dashboard-hero-side {
      display: grid;
      gap: 14px;
      align-content: start;
      padding-top: 20px;
    }
    .dashboard-list {
      display: grid;
      gap: 10px;
    }
    .dashboard-list-item {
      display: grid;
      gap: 4px;
      padding: 11px 12px;
      border-radius: 12px;
      border: 1px solid var(--border);
      background: rgba(255, 255, 255, 0.03);
    }
    .dashboard-list-item strong {
      font-size: 0.9rem;
    }
    .dashboard-section {
      display: grid;
      gap: 12px;
      padding-top: 18px;
    }
    .dashboard-section-head {
      display: flex;
      align-items: end;
      justify-content: space-between;
      gap: 12px;
    }
    .dashboard-section-head p {
      margin: 0;
      max-width: 70ch;
    }
    .dashboard-section-grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(240px, 1fr));
      gap: 14px;
    }
    .dash-card {
      display: grid;
      gap: 12px;
      align-content: start;
      min-height: 100%;
      padding-top: 20px;
    }
    .dash-card h3 { margin-bottom: 2px; }
    .dash-card p { min-height: 0; line-height: 1.5; }
    .dash-card.primary {
      background: linear-gradient(180deg, rgba(255, 255, 255, 0.03), transparent 48%), var(--card);
    }
    .dash-actions { display: flex; gap: 10px; flex-wrap: wrap; margin-top: auto; }
    .dash-actions .btn { min-width: 0; }
    .dashboard-note {
      margin: 0;
      color: var(--muted);
      font-size: 0.88rem;
      line-height: 1.45;
    }
    .metric-card h3 { margin: 0 0 14px; }
    .metric-card .table-scroll { border-radius: 10px; }
    .metric-card .table-scroll > table {
      min-width: 0;
      width: 100%;
      table-layout: fixed;
    }
    .metric-table td {
      vertical-align: middle;
      line-height: 1.35;
    }
    .metric-table td:first-child {
      width: 58%;
      font-weight: 600;
    }
    .metric-table td:last-child {
      width: 42%;
      text-align: right;
      white-space: nowrap;
      font-variant-numeric: tabular-nums;
    }
    .metric-table tr:last-child td { border-bottom: 0; }
    .history-table th:not(:first-child),
    .history-table td:not(:first-child) { text-align: right; }
    .history-table td:first-child { width: 44%; }
    .table-scroll {
      width: 100%;
      overflow-x: auto;
      -webkit-overflow-scrolling: touch;
      border: 1px solid var(--border);
      border-radius: 10px;
    }
    .table-scroll > table {
      min-width: 760px;
      margin: 0;
    }
    .members-filter-form {
      display: flex;
      flex-wrap: wrap;
      gap: 12px;
      align-items: end;
      margin-bottom: 16px;
    }
    .members-filter-field {
      flex: 1 1 260px;
      display: grid;
      gap: 6px;
    }
    .members-table-wrap > table { min-width: 980px; }
    .members-action-form {
      display: grid;
      gap: 8px;
      min-width: 280px;
    }
    .members-action-grid {
      display: grid;
      grid-template-columns: 1fr 1fr;
      gap: 8px;
    }
    .members-button-grid {
      display: grid;
      grid-template-columns: repeat(3, minmax(0, 1fr));
      gap: 8px;
    }
    .members-mobile-list { display: none; }
    .members-mobile-card {
      display: grid;
      gap: 12px;
      margin-bottom: 12px;
    }
    /* Sidebar layout for new UI design */
    .app-container {
      display: grid;
      grid-template-columns: var(--sidebar-width, 240px) 1fr;
      min-height: calc(100vh - 70px);
    }
    .sidebar {
      background: var(--card);
      border-right: 1px solid var(--border);
      padding: 16px;
      overflow-y: auto;
      position: sticky;
      top: 0;
      height: calc(100vh - 70px);
    }
    .sidebar h3 {
      margin: 0 0 16px 0;
      font-size: 0.85rem;
      font-weight: 700;
      color: var(--muted);
      text-transform: uppercase;
      letter-spacing: 0.05em;
    }
    .sidebar-section {
      margin-bottom: 20px;
    }
    .sidebar-section ul {
      list-style: none;
      margin: 0;
      padding: 0;
      display: grid;
      gap: 4px;
    }
    .sidebar-section li {
      margin: 0;
    }
    .sidebar-section a {
      display: block;
      padding: 8px 10px;
      border-radius: 8px;
      text-decoration: none;
      color: var(--fg);
      font-size: 0.9rem;
      transition: background 0.15s;
    }
    .sidebar-section a:hover {
      background: rgba(255,255,255,0.04);
    }
    .sidebar-section a.active {
      background: var(--btn-bg);
      color: #fff;
    }
    .main-content {
      padding: 22px 16px;
    }
    .main-content .wrap {
      max-width: none;
      padding: 0;
      margin: 0;
    }
    @media (max-width: 900px) {
      .app-container {
        grid-template-columns: 1fr;
      }
      .sidebar {
        position: fixed;
        top: 60px;
        left: -260px;
        width: 240px;
        height: calc(100vh - 60px);
        z-index: 100;
        transition: left 0.2s ease;
      }
      .sidebar.open {
        left: 0;
      }
      .main-content {
        padding: 16px 10px;
      }
      .sidebar-toggle {
        position: fixed;
        top: 60px;
        left: 10px;
        z-index: 99;
        background: var(--btn-bg);
        color: #fff;
        border: 0;
        border-radius: 8px;
        padding: 8px 12px;
        cursor: pointer;
      }
      .sidebar-toggle .icon {
        display: inline-block;
        width: 20px;
        height: 2px;
        background: #fff;
        margin: 5px 0;
      }
      .sidebar-overlay {
        display: none;
      }
      .sidebar.open ~ .sidebar-overlay {
        display: block;
        position: fixed;
        top: 0;
        left: 0;
        right: 0;
        bottom: 0;
        background: rgba(0,0,0,0.5);
        z-index: 90;
      }
    }
    .members-mobile-card h3 {
      margin: 0 0 4px;
    }
    .members-mobile-card p {
      margin: 0;
    }
    .members-mobile-head {
      display: flex;
      justify-content: space-between;
      gap: 12px;
      align-items: start;
    }
    .members-mobile-state {
      color: var(--muted);
      font-size: 0.88rem;
      text-align: right;
      max-width: 40%;
    }
    .members-mobile-meta {
      display: grid;
      gap: 10px;
      grid-template-columns: 1fr 1fr;
    }
    .members-mobile-meta div {
      display: grid;
      gap: 4px;
    }
    .members-mobile-meta strong {
      font-size: 0.78rem;
      letter-spacing: 0.05em;
      text-transform: uppercase;
      color: var(--muted);
    }
    .members-pagination {
      display: flex;
      gap: 8px;
      margin-top: 14px;
      flex-wrap: wrap;
      align-items: center;
    }
    .members-jump-form {
      display: flex;
      gap: 8px;
      align-items: center;
      margin-left: auto;
    }
    .members-jump-form input[type=number] { width: 90px; }
    @media (max-width: 1180px) {
      .dashboard-hero { grid-template-columns: 1fr; }
    }
    @media (max-width: 1080px) { .dash-grid { grid-template-columns: 1fr 1fr; } }
    @media (max-width: 900px) {
      .grid { grid-template-columns: 1fr; }
      .dash-grid { grid-template-columns: 1fr; }
      .dashboard-section-head { align-items: start; flex-direction: column; }
      .dashboard-section-grid { grid-template-columns: 1fr 1fr; }
      header { padding: 10px 12px; align-items: center; }
      .wrap { margin: 14px auto; padding: 0 10px; }
      .card { padding: 14px; }
      .header-toprow { width: 100%; align-items: flex-start; }
      .header-tools { margin-left: 0; width: auto; flex-shrink: 0; }
      .header-right.desktop-nav { display: none; }
      .mobile-quickbar { display: none; }
      .mobile-nav { display: block; width: 100%; }
      .mobile-nav[open] .mobile-nav-panel { display: grid; }
      .mobile-nav:not([open]) .mobile-nav-panel { display: none; }
      .mobile-nav .mobile-nav-panel {
        display: none;
        margin-top: 10px;
        padding: 14px;
        border: 1px solid var(--border);
        border-radius: 12px;
        background: var(--card);
        box-shadow: 0 16px 40px rgba(0, 0, 0, 0.2);
        gap: 12px;
        max-height: 70vh;
        overflow-y: auto;
      }
      .mobile-nav summary { width: 100%; }
      .nav-select { width: 100%; max-width: 100%; min-width: 0; }
      .theme-switch { width: 100%; }
      .header-tools .theme-switch { display: none; }
      .theme-btn { flex: 1; min-height: 42px; }
      .current-user-email { display: block; }
      .dash-actions .btn { width: 100%; }
      .dashboard-pill { min-width: 0; flex: 1 1 180px; }
      th, td { padding: 8px; }
      .table-scroll > table { min-width: 680px; }
      .members-table-wrap > table { min-width: 860px; }
      .members-button-grid { grid-template-columns: 1fr 1fr; }
    }
    @media (max-width: 600px) {
      .card { border-radius: 10px; }
      .table-scroll > table { min-width: 620px; }
      .header-toprow { flex-direction: column; align-items: stretch; }
      .header-tools { width: 100%; flex-direction: column; align-items: stretch; }
      .dashboard-section-grid { grid-template-columns: 1fr; }
      .dashboard-pill-row { display: grid; grid-template-columns: 1fr 1fr; }
      .dashboard-pill { min-width: 0; }
      .mobile-link-grid { grid-template-columns: 1fr; }
      .members-table-wrap { display: none; }
      .members-mobile-list { display: block; }
      .members-mobile-meta { grid-template-columns: 1fr; }
      .members-action-grid { grid-template-columns: 1fr; }
      .members-button-grid { grid-template-columns: 1fr; }
      .members-jump-form {
        margin-left: 0;
        width: 100%;
        display: grid;
        grid-template-columns: 1fr;
      }
      .members-jump-form input[type=number] { width: 100%; }
    }

    /* --- Binder layout ------------------------------------------------- */
    .header-server { display: block; margin-top: 8px; text-decoration: none; line-height: 1.15; }
    .header-server-name { display: block; font-weight: 700; font-size: 1.02rem; color: var(--fg); }
    .header-server-caption { display: block; font-size: 0.76rem; letter-spacing: 0.12em; text-transform: uppercase; color: var(--muted); }
    .header-server:hover .header-server-name { color: var(--link); }

    .role-pill {
      display: inline-flex; align-items: center; gap: 6px;
      padding: 4px 10px; border-radius: 999px;
      font-size: 0.74rem; font-weight: 700; letter-spacing: 0.06em; text-transform: uppercase;
      border: 1px solid var(--border);
    }
    .role-pill-admin { background: #14351f; color: #8ef0ac; border-color: #1f6b3a; }
    .role-pill-editor { background: #1a2c4a; color: #a9ccff; border-color: #2f558c; }
    .role-pill-guest { background: #2b2438; color: #d9c7ff; border-color: #4d3d6b; }
    body[data-theme="light"] .role-pill-admin { background: #dcfce7; color: #14532d; border-color: #86efac; }
    body[data-theme="light"] .role-pill-editor { background: #dbeafe; color: #1e3a8a; border-color: #93c5fd; }
    body[data-theme="light"] .role-pill-guest { background: #ede9fe; color: #4c1d95; border-color: #c4b5fd; }

    .section-eyebrow {
      margin: 0 0 6px; font-size: 0.76rem; letter-spacing: 0.14em; text-transform: uppercase;
      color: var(--muted); font-weight: 700;
    }

    .announcement {
      border: 1px solid var(--border); border-left: 4px solid var(--link);
      background: var(--card); border-radius: 10px;
      padding: 12px 14px; margin: 0 0 16px;
    }
    .announcement-title { margin: 0 0 6px; font-size: 1.02rem; }
    .announcement-body { margin: 0; color: var(--muted); font-size: 0.92rem; line-height: 1.5; }
    .announcement-warning { margin: 8px 0 0; font-size: 0.9rem; color: #fbbf24; line-height: 1.45; }
    body[data-theme="light"] .announcement-warning { color: #92400e; }

    .server-hero { margin: 4px 0 14px; }
    .server-hero h1 { margin: 0; font-size: 1.9rem; line-height: 1.15; word-break: break-word; }
    .server-hero .server-hero-caption {
      display: block; margin-top: 4px; font-size: 0.8rem; letter-spacing: 0.16em;
      text-transform: uppercase; color: var(--muted);
    }

    .binder-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(240px, 1fr)); gap: 12px; margin: 0 0 18px; }
    .binder-card {
      display: block; text-decoration: none; color: inherit;
      border: 1px solid var(--border); border-top: 4px solid var(--link);
      border-radius: 10px; background: var(--card); padding: 12px 14px;
    }
    .binder-card:hover { border-color: var(--link); }
    .binder-card h3 { margin: 0 0 6px; font-size: 1rem; }
    .binder-card p { margin: 0; color: var(--muted); font-size: 0.88rem; line-height: 1.45; }
    .binder-card .binder-count { display: block; margin-top: 8px; font-size: 0.78rem; color: var(--muted); letter-spacing: 0.04em; }

    .page-index { list-style: none; margin: 0; padding: 0; display: grid; gap: 10px; }
    .page-index li { border: 1px solid var(--border); border-radius: 10px; background: var(--card); padding: 10px 12px; }
    .page-index a { font-weight: 600; text-decoration: none; }
    .page-index p { margin: 4px 0 0; color: var(--muted); font-size: 0.88rem; }

    .nav-jump-input { width: 100%; margin-bottom: 8px; }
    .nav-jump-hint { margin: 6px 0 0; font-size: 0.8rem; color: var(--muted); }

    .tips-list { margin: 0; padding-left: 18px; color: var(--muted); font-size: 0.9rem; line-height: 1.55; }
    .tips-list li { margin-bottom: 6px; }
  </style>
</head>
<body data-theme="black">
  <header>
    <div class="header-toprow">
      <div class="header-brand">
        <strong>Discord Bot Admin</strong>
        <span class="header-version">{{ web_gui_version }}</span>
        {% if current_guild_name %}
        <a class="header-server" href="{{ url_for('dashboard') }}" title="Back to this server's home page">
          <span class="header-server-name">{{ current_guild_name }}</span>
          <span class="header-server-caption">Dashboard</span>
        </a>
        {% endif %}
      </div>
      <div class="header-tools">
        {% if current_email %}
        <span class="role-pill {{ 'role-pill-admin' if is_admin else ('role-pill-editor' if can_write else 'role-pill-guest') }}"
              title="Your group: {{ current_role_label }}">{{ 'Admin' if is_admin else ('Editor' if can_write else 'Guest') }}</span>
        {% endif %}
        {% if current_email %}
        <details class="mobile-nav">
          <summary>Menu</summary>
          <div class="mobile-nav-panel">
            <div class="mobile-user-block">
              <span class="current-user">{{ current_display_name or current_email }} ({{ current_role_label }})</span>
              {% if current_display_name and current_display_name != current_email %}
                <span class="current-user-email">{{ current_email }}</span>
              {% endif %}
              {% if current_guild_name %}<span class="current-user">Server: {{ current_guild_name }}</span>{% endif %}
            </div>
            <div class="mobile-panel-section">
              <p class="mobile-panel-title">Quick Jump</p>
              <label class="sr-only" for="mobile-nav-jump-input">Search pages</label>
              <input id="mobile-nav-jump-input" class="nav-jump-input" type="search" placeholder="Search pages…" autocomplete="off">
              <label class="sr-only" for="mobile-nav-page-select">Open page</label>
              <select id="mobile-nav-page-select" class="nav-select nav-page-select nav-jump-select">
                <option value="">Go to page...</option>
                {% for nav_group in nav_groups %}
                <optgroup label="{{ nav_group.label }}">
                  {% for nav_endpoint, nav_label in nav_group["items"] %}
                  <option value="{{ url_for(nav_endpoint) }}" data-label="{{ nav_label }}">{{ nav_label }}</option>
                  {% endfor %}
                </optgroup>
                {% endfor %}
                {% if github_wiki_url %}<option value="{{ github_wiki_url }}" data-external="1" data-label="GitHub Wiki">GitHub Wiki</option>{% endif %}
              </select>
              <p class="nav-jump-hint" data-nav-jump-hint hidden></p>
            </div>
            <div class="mobile-panel-section">
              <p class="mobile-panel-title">Theme</p>
              <div class="theme-switch" aria-label="Theme selector">
                {% for theme_option in theme_options %}
                <button type="button" class="theme-btn" data-theme-choice="{{ theme_option.value }}">{{ theme_option.label }}</button>
                {% endfor %}
              </div>
            </div>
          </div>
        </details>
        {% endif %}
        <div class="theme-switch" aria-label="Theme selector">
          {% for theme_option in theme_options %}
          <button type="button" class="theme-btn" data-theme-choice="{{ theme_option.value }}">{{ theme_option.label }}</button>
          {% endfor %}
        </div>
      </div>
    </div>
    {% if current_email %}
    <div class="mobile-quickbar">
      <div class="header-chip">
        <strong>Server</strong>
        <span>{{ current_guild_name or "No server selected" }}</span>
      </div>
      <div class="mobile-link-grid">
        <a class="btn secondary" href="{{ url_for('guilds_page') }}">Servers</a>
        <a class="btn secondary" href="{{ url_for('account') }}">My Account</a>
        <a class="btn secondary" href="{{ url_for('members_page') }}">Members</a>
        <a class="btn secondary" href="{{ url_for('member_activity_page') }}">Member Activity</a>
        <a class="btn secondary" href="{{ url_for('logout') }}">Logout</a>
        {% if current_role not in ("glinet_read_only", "glinet_rw") %}
        <a class="btn secondary" href="{{ url_for('dashboard') }}">Dashboard</a>
        {% endif %}
      </div>
    </div>
    {% endif %}
    <div class="header-right desktop-nav">
      {% if current_email %}
        <nav class="nav-controls">
          <span class="current-user">{{ current_display_name or current_email }} ({{ current_role_label }})</span>
          {% if current_display_name and current_display_name != current_email %}
            <span class="current-user-email">({{ current_email }})</span>
          {% endif %}
          {% if current_guild_name %}<span class="current-user">Server: {{ current_guild_name }}</span>{% endif %}
          {% if current_role not in ("glinet_read_only", "glinet_rw") %}
          <a class="btn secondary" href="{{ url_for('guilds_page') }}">Servers</a>
          <a class="btn secondary" href="{{ url_for('dashboard') }}">Dashboard</a>
          {% endif %}
          <a class="btn secondary" href="{{ url_for('logout') }}">Logout</a>
          <label class="sr-only" for="desktop-nav-page-select">Open page</label>
          <select id="desktop-nav-page-select" class="nav-select nav-page-select">
                <option value="">Go to page...</option>
                {% for nav_group in nav_groups %}
                <optgroup label="{{ nav_group.label }}">
                  {% for nav_endpoint, nav_label in nav_group["items"] %}
                  <option value="{{ url_for(nav_endpoint) }}">{{ nav_label }}</option>
                  {% endfor %}
                </optgroup>
                {% endfor %}
                {% if github_wiki_url %}<option value="{{ github_wiki_url }}" data-external="1">GitHub Wiki</option>{% endif %}
          </select>
        </nav>
      {% endif %}
    </div>
  </header>
  <div class="wrap">
    {% with messages = get_flashed_messages(with_categories=true) %}
      {% for category, message in messages %}
        <div class="flash {{ category }}">{{ message }}</div>
      {% endfor %}
    {% endwith %}
    {% if current_email and not is_admin %}
      {% if can_write %}
      <div class="flash">{{ current_role_label }} — changes are limited to the areas this group holds.</div>
      {% else %}
      <div class="flash">{{ current_role_label }} — view only; changes are blocked.</div>
      {% endif %}
    {% endif %}
    {% if current_section and request.endpoint != "dashboard" %}
    <p class="section-eyebrow">{{ current_section.icon }} {{ current_section.label }}</p>
    {% endif %}
    {% if announcement %}
    <section class="announcement" role="note">
      <h2 class="announcement-title">{{ announcement[0] }}</h2>
      <p class="announcement-body">{{ announcement[1] }}</p>
      {% if announcement[2] %}
      <p class="announcement-warning"><strong>Careful:</strong> {{ announcement[2] }}</p>
      {% endif %}
    </section>
    {% endif %}
    {{ body_html | safe }}
  </div>
  <script>
    (function () {
      const storageKey = "web_theme_choice";
      const fallbackTheme = "black";
      const allowedChoices = {{ theme_values_json | safe }};
      const allowed = Object.fromEntries(allowedChoices.map((themeName) => [themeName, true]));

      function setTheme(theme) {
        const selected = allowed[theme] ? theme : fallbackTheme;
        document.body.setAttribute("data-theme", selected);
        try {
          window.localStorage.setItem(storageKey, selected);
        } catch (error) {}
        document.querySelectorAll("[data-theme-choice]").forEach((btn) => {
          btn.classList.toggle("active", btn.getAttribute("data-theme-choice") === selected);
        });
      }

      let stored = fallbackTheme;
      try {
        stored = window.localStorage.getItem(storageKey) || fallbackTheme;
      } catch (error) {}
      setTheme(stored);

      document.querySelectorAll("[data-theme-choice]").forEach((btn) => {
        btn.addEventListener("click", function () {
          setTheme(btn.getAttribute("data-theme-choice"));
        });
      });

      document.querySelectorAll(".nav-page-select").forEach((navPageSelect) => {
        navPageSelect.addEventListener("change", function () {
          const option = navPageSelect.options[navPageSelect.selectedIndex];
          const target = option ? option.value : "";
          if (!target) {
            return;
          }
          const external = option.getAttribute("data-external") === "1";
          if (external) {
            window.open(target, "_blank", "noopener,noreferrer");
          } else {
            window.location.href = target;
          }
          navPageSelect.value = "";
        });
      });

      document.querySelectorAll(".wrap table").forEach((table) => {
        const parent = table.parentElement;
        if (!parent || parent.classList.contains("table-scroll")) {
          return;
        }
        const wrapper = document.createElement("div");
        wrapper.className = "table-scroll";
        parent.insertBefore(wrapper, table);
        wrapper.appendChild(table);
      });

      // Quick Jump: type to filter the page list, Enter opens the first match.
      const jumpInput = document.getElementById("mobile-nav-jump-input");
      const jumpSelect = document.querySelector(".nav-jump-select");
      const jumpHint = document.querySelector("[data-nav-jump-hint]");
      if (jumpInput && jumpSelect) {
        const groups = Array.from(jumpSelect.querySelectorAll("optgroup"));
        const options = Array.from(jumpSelect.querySelectorAll("option"));
        const applyFilter = function () {
          const needle = jumpInput.value.trim().toLowerCase();
          let matches = 0;
          options.forEach((option) => {
            const label = (option.getAttribute("data-label") || option.textContent || "").toLowerCase();
            const hit = !needle || label.indexOf(needle) !== -1;
            option.hidden = !hit;
            if (hit && option.value) {
              matches += 1;
            }
          });
          groups.forEach((group) => {
            const anyVisible = Array.from(group.querySelectorAll("option")).some((option) => !option.hidden);
            group.hidden = !anyVisible;
          });
          if (jumpHint) {
            jumpHint.hidden = !needle;
            jumpHint.textContent = needle
              ? (matches === 1 ? "1 page matches" : matches + " pages match")
              : "";
          }
          return matches;
        };
        jumpInput.addEventListener("input", applyFilter);
        jumpInput.addEventListener("keydown", function (event) {
          if (event.key !== "Enter") {
            return;
          }
          event.preventDefault();
          applyFilter();
          const first = options.find((option) => option.value && !option.hidden);
          if (first) {
            if (first.getAttribute("data-external") === "1") {
              window.open(first.value, "_blank", "noopener,noreferrer");
            } else {
              window.location.href = first.value;
            }
          }
        });
      }

      // Ask before any state-changing submit. Forms that already carry an onsubmit
      // confirm, or that ask for a password (sign-in, password change), are left alone.
      document.querySelectorAll("form").forEach((form) => {
        if ((form.getAttribute("method") || "").toLowerCase() !== "post") {
          return;
        }
        if (form.dataset.noConfirm === "1" || form.hasAttribute("onsubmit")) {
          return;
        }
        if (form.querySelector("input[type=password]")) {
          return;
        }
        form.addEventListener("submit", function (event) {
          if (form.dataset.confirmed === "1") {
            return;
          }
          const message = form.dataset.confirmLabel || "Apply this change?";
          if (!window.confirm(message)) {
            event.preventDefault();
            return;
          }
          form.dataset.confirmed = "1";
        });
      });
    })();
  </script>
</body>
</html>"""
