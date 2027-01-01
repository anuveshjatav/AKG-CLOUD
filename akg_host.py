"""AKG HOST: free cloud drive. Files, users aur settings sab Telegram channel mein rehte hain."""
import asyncio
import base64
import hashlib
import hmac
import html
import ipaddress
import json
import logging
import mimetypes
import os
import re
import secrets
import socket
import tempfile
import time
from pathlib import Path
from urllib.parse import quote, unquote, urljoin, urlsplit

import aiohttp
from aiohttp import web
from aiohttp.resolver import ThreadedResolver
from pyrogram import Client, enums, filters, idle, utils
from pyrogram.handlers import MessageHandler
from pyrogram.types import InputMediaDocument

# Pyrogram 2.0.106 naye channel IDs par "Peer id invalid" deta hai; ye uska fix hai.
utils.MIN_CHANNEL_ID = -1007852516352

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("akg-host")


def env(name, default=""):
    return os.environ.get(name, default).strip()


API_ID = int(env("API_ID", "0") or 0)
API_HASH = env("API_HASH")
BOT_TOKEN = env("BOT_TOKEN")
BIN_CHANNEL = int(env("BIN_CHANNEL", "0") or 0)
SECRET_KEY = env("SECRET_KEY")
ADMIN_PASSWORD = env("ADMIN_PASSWORD")
ADMIN_EMAIL = env("ADMIN_EMAIL").lower()
BASE_URL = (env("BASE_URL") or env("RENDER_EXTERNAL_URL") or "http://localhost:8080").rstrip("/")
PORT = int(env("PORT", "8080") or 8080)
ALLOWED_USERS = {int(x) for x in re.split(r"[,\s]+", env("ALLOWED_USERS")) if x.isdigit()}

# Google login (Firebase). Teeno set hon tabhi button dikhta hai.
FIREBASE = {"apiKey": env("FIREBASE_API_KEY"), "authDomain": env("FIREBASE_AUTH_DOMAIN"),
            "projectId": env("FIREBASE_PROJECT_ID")}

CHUNK = 1024 * 1024
GB = 1024 ** 3
MAX_FILE = 2000 * CHUNK  # bot account ki per-file limit
DEFAULT_QUOTA = int(float(env("USER_QUOTA_GB", "5") or 5) * GB)
SESSION_SECONDS = 7 * 24 * 3600
DB_NAME = "akg_users.json"

bot = None
ready = False
files = {}  # message_id -> info
db = {"users": {}, "registration": False}
db_message = None
db_lock = asyncio.Lock()
transfers = asyncio.Semaphore(2)
reserved = {}  # user -> upload ke dauran roki gayi bytes
failures = {}  # username -> (count, last_time)
jobs = {}  # import jobs
sessions = {}  # chunk upload sessions
hits = {}  # API key -> (minute, count)
PART = 8 * CHUNK
RATE_PER_MINUTE = 600


def fail(cls, text):
    raise cls(text=text)


# ---------- logo ----------
LOGO = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAbwAAAEfCAMAAAAN5oOtAAACQFBMVEUnZuIPVukAlN4BH6kSkd8hGrEaZt1SJ7Q0KrIZ0flNJ7Ud"
    "Ks8FH99LDMYAXLpmLM8rRrsAaeUAw/Amh95JGb0yLrQXQrkHAHwtRLQzk99AALIAAAAGx/gLqPQxONoOd/ENh/IlRuMPafAKtfUN"
    "l/NNCtdGF9g4KNYsOuEXVuwbSucXOsclVegK0/wDAa5DJtYuQ9stlu4stvIlKrYuqPApd+wXN70q1vsrh+wWRNkqZ+sp5/0AAI4A"
    "AK0sx/Yn8v0pJ8YzLNAAAG0+HdVLMswvSNY6KeEwmOsxNtIAAE4xVtobh+ZIFuElpusrqe0bducAACwtALAwt+8alucmNc4ARtEA"
    "V9QqeehoM9QEAZkvVdoriOpLLtId8f4jiOgJmOkapu0vd+4viOxYMNYd7f0rS9gAN84Zx/cvqewld+cklusrl+wrtu9QDOAGZtgX"
    "a+krN9Ew0/gISNUkyfcAp+owZ+YAF7AIh+krU9wwWeJnMNMKF8gYJ8oENdAAZNUIduYAhdYrVuMwZtwryvdOLMwpI7kAd9RFFLcA"
    "AsoAJs0HuPQvyfdQF8hQJMwIZupkK88FV9grGsUAB8cFKcwYaNwAdecAheYJpukAt+0JxfQGBbokte8r1PhFBblCI+FiJctlKdUA"
    "GcgaSdQxA7MkSNYAZ9MkVNgAGcwZGcYAKMwASOYFd9oatvIk0foARrYAZ+QEitkAme8AJrcANs04LskvdN4AR9EAd80add4vS+Ar"
    "ZukOCcMANq0ANucAV9IAW+L+lNYoAAAAwHRSTlOeWxscZGLu7O5woG0oVx/N3Bg5l2+xaCW/8DgA///9///+/////////v////3/"
    "L//9+fn/+vv//Pz/+/8REvv+krIN//bO/9HPC/pz/5GwcQk20XGXLSyr8ivMscb/jFJwzdDR/7IsbcySjbGx/05pr9FQjyzRMk+x"
    "z9VSbEsxTzWx+6+0iTD/FTBOz2qPUK9MbzBMbDUwUjJSSZCvS/+S/y5xSIwWkBhsGDRMb5AUMUsxEBvG/xQVcMuvURYyFi/9MxAL"
    "AAAs5ElEQVR42u2diUMT1/bHca9dX9/y2yYkIQkhCSEkeYmEmKBGUMAHIgiCtIC8irjUatVq61Kt1ta91lZr7WLV2vq6L6/t6/b+"
    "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"
)


# ---------- API docs ----------
DOCS_PAGE = r"""<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>AKG CLOUD API</title>
<style>body{font-family:system-ui;background:#080b14;color:#eef1ff;max-width:780px;margin:auto;padding:20px;line-height:1.6}
pre{background:#ffffff10;border:1px solid #ffffff22;border-radius:14px;padding:14px;overflow:auto}h2{margin-top:26px;color:#7dd3fc}a{color:#8ab4ff}code{color:#c4b5fd}</style>
<h1>AKG CLOUD API</h1><p>Base URL: <code>{base}</code></p>
<p>Website par login karke <b>API</b> button se key banayein. Har request mein header bhejein:</p>
<pre>Authorization: Bearer YOUR_API_KEY</pre>
<h2>File upload</h2><pre>curl -H "Authorization: Bearer KEY" -F "file=@video.mp4" "{base}/files?folder=Videos"</pre>
<p>Jawab mein <code>stream</code>, <code>download</code> aur <code>watch</code> links milte hain.</p>
<h2>Website (JavaScript)</h2><pre>const r = await fetch("{base}/files?name=" + encodeURIComponent(file.name), {
  method: "PUT", headers: {Authorization: "Bearer " + KEY}, body: file });
const data = await r.json();</pre>
<p>API key public website ke code mein mat rakhein, warna koi bhi aapke account mein upload ya delete kar sakta hai.</p>
<h2>URL upload</h2><pre>curl -H "Authorization: Bearer KEY" -H "Content-Type: application/json" \
  -d '{"url":"https://example.com/file.mp4","folder":"Imports"}' {base}/import
curl -H "Authorization: Bearer KEY" {base}/import</pre>
<h2>Tez, resumable upload (badi files)</h2><pre>POST   {base}/upload/init        {"name":"a.mp4","size":123456,"folder":""}
PUT    {base}/upload/ID/0        (part ke raw bytes, part_size ke hisaab se)
GET    {base}/upload/ID          (kaunse part aa chuke)
POST   {base}/upload/ID/complete
DELETE {base}/upload/ID</pre>
<p>3-4 parts ek saath bhej sakte hain.</p>
<h2>Manage</h2><pre>GET    {base}/me
GET    {base}/files
GET    {base}/files/ID
PATCH  {base}/files/ID   {"name":"naya.mp4","folder":"x","star":true,"revoke":true}
DELETE {base}/files/ID</pre>
<p>Limit: 2 GB per file, 600 requests per minute. Errors: <code>{"error":"..."}</code></p>"""


# ---------- home page ----------
HOME_PAGE = r"""<!doctype html>
<html lang="hi">
<head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>AKG CLOUD</title><link rel="icon" href="/logo.png">
<style>
:root{--bg:#080b14;--fg:#eef1ff;--mut:#9aa4c4;--card:#ffffff0b;--line:#ffffff1c}
:root.light{--bg:#f4f5fb;--fg:#171a2b;--mut:#5b6484;--card:#ffffffd9;--line:#1b1f3a22}
*{box-sizing:border-box;margin:0}[hidden]{display:none!important}
body{font-family:system-ui,sans-serif;color:var(--fg);min-height:100vh;padding:18px;
 background:radial-gradient(900px 500px at 10% -10%,#7c3aed33,transparent),radial-gradient(800px 500px at 100% 0,#0ea5e933,transparent),var(--bg)}
main{max-width:900px;margin:auto}
header,.line{display:flex;gap:8px;align-items:center;flex-wrap:wrap}
header{justify-content:space-between;margin-bottom:22px}
.logo{font-weight:800;font-size:24px;letter-spacing:2px;background:linear-gradient(90deg,#a78bfa,#38bdf8);-webkit-background-clip:text;background-clip:text;color:transparent}
.card{background:var(--card);border:1px solid var(--line);border-radius:20px;padding:20px;margin-bottom:14px;box-shadow:0 14px 40px #0003}
.muted{color:var(--mut);font-size:14px}
button,.btn{border:1px solid var(--line);border-radius:12px;padding:9px 14px;font:600 14px system-ui;cursor:pointer;color:var(--fg);background:var(--card);text-decoration:none}
.primary{background:linear-gradient(90deg,#7c3aed,#0ea5e9);color:#fff;border:0}
input,select{padding:12px;border-radius:12px;border:1px solid var(--line);background:var(--card);color:var(--fg);font-size:15px;min-width:0}
option{color:#000}
.grow{flex:1;min-width:180px;word-break:break-all}
#auth{max-width:400px;margin:8vh auto;display:grid;gap:12px}
#drop{display:block;text-align:center;border:2px dashed #7c8cff88;border-radius:20px;padding:34px 14px;margin-bottom:14px;cursor:pointer}
#drop.over{background:#7c3aed22}
.row{display:flex;gap:10px;align-items:center;flex-wrap:wrap;padding:12px 0;border-top:1px solid var(--line)}
.bar{height:8px;background:var(--line);border-radius:9px;overflow:hidden;width:100%;margin-top:8px}
.bar i{display:block;height:100%;width:0;background:linear-gradient(90deg,#7c3aed,#38bdf8)}

/* liquid glass */
:root{--bg:#06060e;--card:#ffffff0d;--line:#ffffff24;--shine:#ffffff55}
:root.light{--bg:#eceefa;--card:#ffffff80;--line:#ffffffcc;--shine:#fff}
body{padding:20px 16px 48px;overflow-x:hidden;background:var(--bg)}
.blob{position:fixed;z-index:-1;border-radius:50%;filter:blur(70px);opacity:.55;animation:float 16s ease-in-out infinite alternate;pointer-events:none}
.b1{width:340px;height:340px;background:#2563eb;top:-80px;left:-90px}
.b2{width:300px;height:300px;background:#c026d3;top:30%;right:-120px;animation-delay:-6s}
.b3{width:320px;height:320px;background:#06b6d4;bottom:-120px;left:10%;opacity:.35;animation-delay:-11s}
@keyframes float{to{transform:translate(60px,80px) scale(1.18)}}
.card,button,.btn,input,select,#drop{background:linear-gradient(135deg,#ffffff1c,#ffffff05 45%,#ffffff12),var(--card);
 border:1px solid var(--line);-webkit-backdrop-filter:blur(22px) saturate(180%);backdrop-filter:blur(22px) saturate(180%);
 box-shadow:inset 0 1px 0 var(--shine),inset 0 -1px 0 #ffffff12,0 12px 34px #0000002e}
.card{border-radius:28px;padding:22px}
button,.btn{border-radius:999px;padding:10px 16px;transition:transform .2s cubic-bezier(.3,1.6,.5,1),filter .2s}
button:hover,.btn:hover{transform:translateY(-2px);filter:brightness(1.25)}
button:active,.btn:active{transform:scale(.94)}
input,select{border-radius:999px;padding:13px 18px}
.primary,button.primary{background:linear-gradient(120deg,#2563ebe6,#7c3aede6,#c026d3e6);color:#fff;border:1px solid #ffffff55}
header{position:sticky;top:10px;z-index:5;padding:10px 12px 10px 18px;border-radius:999px;margin-bottom:26px}
.logo{display:flex;align-items:center;gap:10px;font-size:19px}
.logo i{width:30px;height:30px;border-radius:11px;background:linear-gradient(135deg,#22d3ee,#6366f1 50%,#e879f9);box-shadow:inset 0 2px 3px #ffffffaa,0 0 24px #7c3aed88}
.hero{text-align:center;margin:26px 0 8px}
.hero h1{font-size:clamp(38px,11vw,66px);letter-spacing:-2px;line-height:1.05}
.hero h1 span{color:var(--mut)}
.hero p{margin-top:14px;line-height:1.7;color:var(--mut)}
#auth{margin:24px auto}
#drop{border:1px dashed #a5b4fc88;border-radius:32px;padding:42px 16px}
.row{border-radius:18px;padding:12px}
.row:hover{background:#ffffff0d}
.bar i{box-shadow:0 0 14px #8b5cf6}
@media(prefers-reduced-motion:reduce){.blob{animation:none}button,.btn{transition:none}}

/* premium motion */
.card{position:relative}
.card::after{content:"";position:absolute;inset:0;border-radius:inherit;pointer-events:none;
 background:radial-gradient(260px circle at var(--mx,-300px) var(--my,-300px),#ffffff1f,transparent 70%)}
header.card{position:sticky}
@keyframes rise{from{opacity:0;transform:translateY(22px) scale(.97)}}
.rise{animation:rise .6s cubic-bezier(.2,1.1,.3,1) backwards;animation-delay:calc(var(--i,0)*55ms)}
.logo i{animation:spin 7s linear infinite}@keyframes spin{to{filter:hue-rotate(360deg)}}
.hero h1,.logo{background-size:200% auto}
.hero h1{background-image:linear-gradient(100deg,var(--fg) 40%,#a78bfa 50%,var(--fg) 60%);-webkit-background-clip:text;background-clip:text;color:transparent;animation:shine 5s linear infinite}
@keyframes shine{to{background-position:-200% center}}
.primary{position:relative;overflow:hidden}
.primary::before{content:"";position:absolute;top:0;bottom:0;width:40%;left:-60%;background:linear-gradient(100deg,transparent,#ffffff66,transparent);animation:sweep 3.2s ease-in-out infinite}
@keyframes sweep{60%,100%{left:130%}}
#drop b{display:block;animation:bob 2.6s ease-in-out infinite}@keyframes bob{50%{transform:translateY(-7px)}}
#drop{transition:transform .25s,box-shadow .25s}#drop.over{transform:scale(1.03);box-shadow:0 0 50px #7c3aed99}
.stats{display:flex;gap:18px;align-items:center}
.ring{--p:0;width:104px;height:104px;border-radius:50%;flex:none;display:grid;place-items:center;
 background:conic-gradient(#22d3ee,#8b5cf6,#e879f9 calc(var(--p)*1%),#ffffff1a 0);box-shadow:0 0 34px #7c3aed66}
.ring b{width:80px;height:80px;border-radius:50%;background:var(--bg);display:grid;place-items:center;font-size:17px}
.chips{display:flex;gap:8px;overflow-x:auto;padding:4px 0 12px}.chips button{flex:none}
.chips button.on{background:linear-gradient(120deg,#2563eb,#7c3aed,#c026d3);color:#fff}
.icon{width:46px;height:46px;border-radius:15px;display:grid;place-items:center;font-size:22px;flex:none;
 background:linear-gradient(135deg,#22d3ee55,#8b5cf655,#e879f955);box-shadow:inset 0 1px 0 var(--shine);object-fit:cover}
#list.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(155px,1fr));gap:10px}
#list.grid .row{flex-direction:column;text-align:center;border:1px solid var(--line);justify-content:flex-start}
#list.grid .icon{width:100%;height:96px;font-size:40px}#list.grid .grow{min-width:0;flex:none;width:100%}
.row{transition:background .2s,transform .2s}.row:hover{transform:translateY(-2px)}
dialog{margin:auto;width:min(92vw,440px);color:var(--fg);border:1px solid var(--line);border-radius:30px;padding:22px;
 background:linear-gradient(135deg,#ffffff1f,#ffffff08),#12122acc;-webkit-backdrop-filter:blur(30px) saturate(180%);backdrop-filter:blur(30px) saturate(180%);box-shadow:inset 0 1px 0 var(--shine),0 30px 90px #000a}
:root.light dialog{background:#ffffffe6}
dialog[open]{animation:rise .4s cubic-bezier(.2,1.2,.3,1)}
dialog::backdrop{background:#0008;-webkit-backdrop-filter:blur(6px);backdrop-filter:blur(6px)}
dialog h3{word-break:break-all;margin-bottom:14px}
dialog img,dialog video,dialog audio{width:100%;max-height:60vh;border-radius:18px;margin-bottom:12px;object-fit:contain}
.sheet{display:flex;gap:8px;flex-wrap:wrap;margin-top:12px}dialog input{width:100%}
#toast{position:fixed;left:50%;bottom:24px;transform:translate(-50%,140px);opacity:0;z-index:20;padding:13px 22px;border-radius:999px;margin:0;max-width:90vw;transition:.45s cubic-bezier(.2,1.3,.4,1)}
#toast.show{transform:translate(-50%,0);opacity:1}
.bar i{transition:width .3s;background-size:200% 100%;animation:shine 1.4s linear infinite;background-image:linear-gradient(90deg,#7c3aed,#38bdf8,#e879f9,#7c3aed)}
@media(prefers-reduced-motion:reduce){*,*::before,*::after{animation:none!important;transition:none!important}}

/* AKG CLOUD logo */
.logo i{display:none}
.logo{animation:none}.logo img{width:46px;height:30px;object-fit:contain;filter:drop-shadow(0 0 8px #22d3eeaa);animation:float-logo 3.5s ease-in-out infinite}
@keyframes float-logo{50%{transform:translateY(-4px)}}
.biglogo{width:min(250px,68vw);display:block;margin:0 auto 10px;animation:pop .9s cubic-bezier(.2,1.5,.4,1) backwards,float-logo 3.5s 1s ease-in-out infinite,glow 3s ease-in-out infinite}
@keyframes pop{from{opacity:0;transform:scale(.4) translateY(30px)}}
@keyframes glow{0%,100%{filter:drop-shadow(0 0 10px #2563eb88)}50%{filter:drop-shadow(0 0 32px #22d3eedd)}}
#splash{position:fixed;inset:0;z-index:50;display:grid;place-content:center;justify-items:center;gap:6px;background:var(--bg);animation:away .5s 1.7s forwards}
#splash b{font-size:30px;letter-spacing:6px;animation:rise .7s .4s backwards}
#splash .load{width:170px;height:4px;border-radius:4px;background:var(--line);overflow:hidden}
#splash .load::after{content:"";display:block;height:100%;background:linear-gradient(90deg,#22d3ee,#4f46e5,#7c3aed);animation:fill 1.6s ease forwards}
@keyframes fill{from{width:0}to{width:100%}}
@keyframes away{to{opacity:0;visibility:hidden}}
@media(prefers-reduced-motion:reduce){#splash{display:none}}
</style>
</head>
<body>
<div class="blob b1"></div><div class="blob b2"></div><div class="blob b3"></div>
<div id="splash" aria-hidden="true"><img class="biglogo" src="/logo.png" alt=""><b>AKG CLOUD</b><div class="load"></div></div>
<main>
<header class="card"><span class="logo"><img src="/logo.png" alt="">AKG CLOUD</span>
 <span class="line"><button id="theme" title="Theme">🌓</button><button id="apiBtn" hidden>🔑 API</button><button id="adminBtn" hidden>Admin</button><button id="logout" hidden>Logout</button></span></header>
<div id="notice" class="card" hidden></div>

<div id="hero" class="hero" hidden><img class="biglogo" src="/logo.png" alt="AKG CLOUD"><h1>Store every <span>file.</span></h1><p>Aapka apna Telegram cloud. Upload karein, play karein, share karein.</p></div>

<form id="auth" class="card" hidden>
 <h2>Welcome</h2>
 <input id="user" placeholder="Username ya email" required autocomplete="username">
 <input id="pass" type="password" placeholder="Password" required autocomplete="current-password">
 <button class="primary">Login</button>
 <button type="button" id="register">Naya account banayein</button>
 <button type="button" id="google" hidden><b style="color:#60a5fa">G</b>&nbsp; Google se login</button>
 <p id="error" class="muted" role="alert"></p>
</form>

<section id="app" hidden>
 <div class="card stats rise"><div class="ring" id="ring"><b id="pct">∞</b></div>
  <div class="grow"><h2 id="hello"></h2><p class="muted" id="usage"></p><p class="muted" id="kinds"></p></div></div>
 <label id="drop" class="card"><b>⬆ Files yahan drop karein</b><p class="muted">ya tap karke chunein · har file 2 GB tak</p><input id="picker" type="file" multiple hidden></label>
 <div id="queue"></div>
 <form id="import" class="card line"><input id="url" class="grow" type="url" placeholder="Direct download link se import karein" required><button class="primary">Import</button></form>
 <div id="jobs"></div>
 <div class="card">
  <div class="line"><input id="search" class="grow" placeholder="🔍 Search">
   <select id="sort"><option value="new">Naye pehle</option><option value="name">Naam</option><option value="size">Size</option></select>
   <button id="mkdir">📁 New folder</button><button id="view">▦ Grid</button></div>
  <div class="chips" id="chips" style="margin-top:12px"></div>
  <div class="line" id="path" style="margin:14px 0 8px"></div>
  <div id="list"></div>
 </div>
</section>

<section id="admin" class="card" hidden>
 <div class="line"><h3 class="grow">Admin panel</h3><button id="reg"></button></div>
 <p class="muted" id="stats"></p><div id="users"></div><h3 style="margin-top:18px">Sab files</h3><div id="allfiles"></div>
</section>
</main>
<dialog id="dlg"></dialog>
<div id="toast" class="card" role="status"></div>
<script>
const $=id=>document.getElementById(id);
let me=null, files=[], folder='', jobsTimer=null, kind='all', grid=false, animate=true, toastTimer;
try{grid=localStorage.grid==='1'}catch(e){}
const kindOf=f=>f.mime.startsWith('video/')?'video':f.mime.startsWith('audio/')?'audio':f.mime.startsWith('image/')&&!f.mime.includes('svg')?'image':(f.mime.includes('pdf')||f.mime.startsWith('text/'))?'doc':'other';
const ICONS={video:'🎬',audio:'🎵',image:'🖼️',doc:'📄',other:'📦'};
const KINDS=[['all','✨ Sab'],['star','⭐ Starred'],['video','🎬 Video'],['audio','🎵 Audio'],['image','🖼️ Photo'],['doc','📄 Docs'],['other','📦 Other']];
function toast(text){const t=$('toast');t.textContent=text;t.classList.add('show');clearTimeout(toastTimer);toastTimer=setTimeout(()=>t.classList.remove('show'),2600)}
function sheet(title,nodes){const d=$('dlg'), bar=el('div','sheet');bar.append(btn('Close',()=>d.close()));d.replaceChildren(el('h3','',title),...nodes,bar);d.showModal();return bar}
function ask(title,value,done){const i=el('input');i.value=value;const bar=sheet(title,[i]);bar.prepend(btn('Save',()=>{$('dlg').close();done(i.value)},'primary'));i.onkeydown=e=>{if(e.key==='Enter'){$('dlg').close();done(i.value)}};i.focus()}
function confirmBox(title,yes){const bar=sheet(title,[]);bar.prepend(btn('Haan',()=>{$('dlg').close();yes()},'primary'))}
const change=(f,data,msg)=>run(async()=>{await api('files/'+f.id,'PATCH',data);await load();toast(msg)});
function copyLink(url){navigator.clipboard.writeText(url).then(()=>toast('✓ Link copy ho gaya'),()=>toast('Copy nahi hua'))}
function preview(f){
  const k=kindOf(f), nodes=[];
  if(k==='image'||k==='video'||k==='audio'){const m=el(k==='image'?'img':k);m.src=f.stream;if(k!=='image'){m.controls=true;m.playsInline=true}else m.alt=f.name;nodes.push(m)}
  nodes.push(el('p','muted',size(f.size)+' · '+(f.folder||'My Drive')));
  const bar=sheet(f.name,nodes), act=(t,fn)=>bar.append(btn(t,fn));
  const dl=el('a','btn primary','⬇ Download');dl.href=f.download;dl.target='_blank';dl.rel='noopener';bar.prepend(dl);
  act('🔗 Copy',()=>copyLink(f.download));
  if(navigator.share) act('📤 Share',()=>navigator.share({title:f.name,url:kindOf(f)==='video'?f.watch:f.download}).catch(()=>{}));
  act(f.star?'★ Unstar':'☆ Star',()=>{$('dlg').close();change(f,{star:!f.star},'Ho gaya')});
  act('✏️ Rename',()=>ask('Naya naam',f.name,v=>{if(v.trim())change(f,{name:v},'Naam badal gaya')}));
  act('📂 Move',()=>ask('Folder ka naam (khali = My Drive)',f.folder,v=>change(f,{folder:v},'Move ho gaya')));
  act('🚫 Purana link band',()=>confirmBox('Purane share link band karein?',()=>change(f,{revoke:true},'Naya link ban gaya')));
  act('🗑 Delete',()=>confirmBox(f.name+' delete karein?',()=>run(async()=>{await api('files/'+f.id,'DELETE');await load();toast('Delete ho gayi')})));
}
$('dlg').addEventListener('close',()=>$('dlg').querySelectorAll('video,audio').forEach(m=>m.pause()));
function countUp(node,to,fmt){const start=performance.now();const step=now=>{const t=Math.min(1,(now-start)/900),v=to*(1-Math.pow(1-t,3));node.textContent=fmt(v);if(t<1)requestAnimationFrame(step)};requestAnimationFrame(step)}
const size=n=>{const u=['B','KB','MB','GB','TB'];let i=0;while(n>=1024&&i<4){n/=1024;i++}return n.toFixed(i?1:0)+' '+u[i]};
const el=(tag,cls,text)=>{const e=document.createElement(tag);if(cls)e.className=cls;if(text!==undefined)e.textContent=text;return e};
const btn=(text,fn,cls)=>{const b=el('button',cls,text);b.type='button';b.onclick=fn;return b};
async function api(path,method='GET',body){
  const r=await fetch('/api/'+path,{method,headers:{'X-Requested-With':'akg','Content-Type':'application/json'},body:body&&JSON.stringify(body)});
  if(!r.ok) throw new Error(await r.text());
  return r.json();
}
const run=async fn=>{try{await fn()}catch(e){toast(e.message)}};

async function load(){
  try{me=await api('me')}catch(e){me=null}
  $('auth').hidden=!!me; $('hero').hidden=!!me; $('app').hidden=!me; $('logout').hidden=!me; $('apiBtn').hidden=!me; $('adminBtn').hidden=!(me&&me.admin);
  $('admin').hidden=true;
  if(!me) return;
  $('notice').hidden=me.ready; $('notice').textContent='Telegram channel abhi connect nahi hua. Bot ko channel mein admin banayein, phir 1 minute baad refresh karein.';
  files=await api('files').catch(()=>[]);
  $('hello').textContent='Namaste, '+(me.email?me.email.split('@')[0]:me.user);
  countUp($('usage'),me.used,v=>files.length+' files · '+size(v)+(me.quota?' / '+size(me.quota):' · unlimited'));
  const pct=me.quota?Math.min(100,me.used/me.quota*100):100;
  $('ring').style.setProperty('--p',pct); if(me.quota) countUp($('pct'),pct,v=>Math.round(v)+'%'); else $('pct').textContent='∞';
  $('kinds').textContent=Object.keys(ICONS).map(k=>[k,files.filter(f=>kindOf(f)===k).length]).filter(x=>x[1]).map(x=>ICONS[x[0]]+' '+x[1]).join('   ');
  render(); pollJobs();
}

function render(){
  const q=$('search').value.toLowerCase(), sort=$('sort').value, rows=[];
  $('list').className=grid?'grid':''; $('view').textContent=grid?'☰ List':'▦ Grid';
  $('chips').replaceChildren(...KINDS.map(([k,t])=>btn(t,()=>{kind=k;animate=true;render()},kind===k?'on':'')));
  const crumbs=[btn('🏠 My Drive',()=>{folder='';animate=true;render()})];
  folder.split('/').filter(Boolean).forEach((part,i,all)=>crumbs.push(btn('› '+part,()=>{folder=all.slice(0,i+1).join('/');animate=true;render()})));
  $('path').replaceChildren(...crumbs); $('path').hidden=!!q||kind!=='all';
  let shown;
  if(q||kind!=='all') shown=files.filter(f=>f.name.toLowerCase().includes(q)&&(kind==='all'||(kind==='star'?f.star:kindOf(f)===kind)));
  else{
    const prefix=folder?folder+'/':'';
    const subs=new Set(files.filter(f=>f.folder.startsWith(prefix)&&f.folder!==folder).map(f=>f.folder.slice(prefix.length).split('/')[0]).filter(Boolean));
    [...subs].sort().forEach(name=>{const r=el('div','row'), open=()=>{folder=prefix+name;animate=true;render()};
      r.append(el('div','icon','📁'),btn(name,open,'grow')); r.firstChild.onclick=open; rows.push(r)});
    shown=files.filter(f=>f.folder===folder);
  }
  shown.sort((a,b)=>sort==='name'?a.name.localeCompare(b.name):sort==='size'?b.size-a.size:b.id-a.id);
  for(const f of shown){
    const row=el('div','row'), info=el('div','grow'), k=kindOf(f);
    let icon=el('div','icon',ICONS[k]);
    if(k==='image'&&f.size<3*1048576){icon=el('img','icon');icon.src=f.stream;icon.loading='lazy';icon.alt=''}
    info.append(el('div','',(f.star?'⭐ ':'')+f.name), el('div','muted',size(f.size)));
    info.style.cursor=icon.style.cursor='pointer'; info.onclick=icon.onclick=()=>preview(f);
    row.append(icon,info,btn('⋯',()=>preview(f))); row.lastChild.setAttribute('aria-label',f.name+' options');
    rows.push(row);
  }
  if(animate) rows.forEach((r,i)=>{r.classList.add('rise');r.style.setProperty('--i',Math.min(i,12))});
  animate=false;
  $('list').replaceChildren(...(rows.length?rows:[el('p','muted rise','✨ Yahan abhi kuch nahi hai.')]));
}

function send(file){
  const box=el('div','card rise'), label=el('div','',file.name), bar=el('div','bar'), fill=el('i'), acts=el('div','sheet');
  let paused=false, cancelled=false, id=null, active=new Set(), wake=null;
  const stop=()=>active.forEach(x=>x.abort());
  const pause=btn('⏸ Pause',()=>{paused=!paused;pause.textContent=paused?'▶ Resume':'⏸ Pause';if(paused)stop();else if(wake)wake()});
  acts.append(pause,btn('✕ Cancel',()=>{cancelled=true;stop();if(wake)wake()}));
  bar.append(fill); box.append(label,bar,acts); $('queue').append(box);
  const dest=folder;
  async function work(){
    const s=await api('v1/upload/init','POST',{name:file.name,size:file.size,folder:dest}); id=s.id;
    const todo=[...Array(s.parts).keys()], sent=Array(s.parts).fill(0), started=Date.now();
    const show=()=>{const done=sent.reduce((a,b)=>a+b,0), speed=done/((Date.now()-started)/1000||1);
      fill.style.width=done/file.size*100+'%';
      label.textContent=file.name+' · '+Math.round(done/file.size*100)+'% · '+size(speed)+'/s · '+Math.ceil((file.size-done)/(speed||1))+'s baaki'};
    const part=i=>new Promise((ok,no)=>{const x=new XMLHttpRequest();active.add(x);
      x.open('PUT','/api/v1/upload/'+id+'/'+i);x.setRequestHeader('X-Requested-With','akg');
      x.upload.onprogress=e=>{sent[i]=e.loaded;show()};
      x.onloadend=()=>{active.delete(x);if(x.status===200){sent[i]=Math.min(s.part_size,file.size-i*s.part_size);show();ok()}else{sent[i]=0;no(new Error(x.responseText||'network error'))}};
      x.send(file.slice(i*s.part_size,(i+1)*s.part_size))});
    const worker=async()=>{let tries=0;while(todo.length&&!cancelled){
      if(paused){await new Promise(r=>{const prev=wake;wake=()=>{r();if(prev)prev()}});continue}
      const i=todo.shift(); if(i===undefined) break;
      try{await part(i);tries=0}catch(e){todo.push(i);if(!paused&&!cancelled){if(++tries>3)throw e;await new Promise(r=>setTimeout(r,1000*tries))}}}};
    await Promise.all([worker(),worker(),worker(),worker()]);
    if(cancelled) return false;
    acts.hidden=true; fill.style.width='100%'; label.textContent=file.name+' · Telegram par bhej rahe hain…';
    await api('v1/upload/'+id+'/complete','POST'); return true;
  }
  return work().then(ok=>{box.remove();if(ok){toast('✓ '+file.name+' upload ho gayi');load()}else if(id)api('v1/upload/'+id,'DELETE').catch(()=>{})})
    .catch(e=>{stop();label.textContent=file.name+': '+e.message;acts.hidden=false;acts.replaceChildren(btn('↻ Retry',()=>{box.remove();send(file)}),btn('✕',()=>box.remove()));if(id)api('v1/upload/'+id,'DELETE').catch(()=>{})});
}
async function sendAll(list){for(const f of [...list]) await send(f)}

async function pollJobs(){
  clearTimeout(jobsTimer);
  const jobs=await api('import').catch(()=>[]);
  $('jobs').replaceChildren(...jobs.map(j=>{const c=el('div','card line');
    c.append(el('div','grow',j.name+' · '+j.status+' · '+size(j.done)+(j.total?' / '+size(j.total):'')));
    if(j.running) c.append(btn('Cancel',()=>run(async()=>{await api('import/'+j.id,'DELETE');pollJobs()})));
    return c}));
  if(jobs.some(j=>j.running)) jobsTimer=setTimeout(async()=>{await pollJobs(); if(!$('jobs').textContent.includes('downloading')&&!$('jobs').textContent.includes('uploading')) load()},2000);
}

async function showAdmin(){
  const d=await api('admin');
  $('admin').hidden=false; $('app').hidden=true; loadAll().catch(()=>{});
  $('reg').textContent='Registration: '+(d.registration?'ON':'OFF');
  $('reg').onclick=()=>run(async()=>{await api('admin','PATCH',{registration:!d.registration});showAdmin()});
  $('stats').textContent=d.users.length+' users · '+d.files+' files · '+size(d.used);
  $('users').replaceChildren(...d.users.map(u=>{const r=el('div','row'), i=el('div','grow');
    i.append(el('div','',(u.email||u.name)+(u.blocked?' (blocked)':'')), el('div','muted',size(u.used)+' / '+size(u.quota)));
    r.append(i, btn('🗑',()=>confirmBox((u.email||u.name)+' aur uski saari files delete karein?',()=>run(async()=>{await api('admin/users/'+u.name,'DELETE');showAdmin();toast('User delete ho gaya')}))), btn('Quota',()=>ask('Quota (GB)',u.quota/2**30,gb=>run(async()=>{await api('admin','PATCH',{user:u.name,quota_gb:Number(gb)});showAdmin();toast('Quota badal gaya')}))),
      btn(u.blocked?'Unblock':'Block',()=>run(async()=>{await api('admin','PATCH',{user:u.name,blocked:!u.blocked});showAdmin()})));
    return r}));
}

async function loadAll(){
  const all=await api('admin/files');
  $('allfiles').replaceChildren(...all.map(f=>{const r=el('div','row'),i=el('div','grow');
    i.append(el('div','',f.name),el('div','muted',f.user+' · '+size(f.size)));
    const a=el('a','btn','⬇');a.href=f.download;a.target='_blank';a.rel='noopener';
    r.append(i,a,btn('🗑',()=>confirmBox(f.name+' delete karein?',()=>run(async()=>{await api('files/'+f.id,'DELETE');loadAll();toast('Delete ho gayi')}))));return r}));
}
function apiSheet(){
  const out=el('input');out.readOnly=true;out.placeholder='Key yahan dikhegi (sirf ek baar)';
  const base=el('p','muted','Base URL: '+location.origin+'/api/v1');
  const bar=sheet('API access',[base,out]), add=(t,fn,c)=>bar.append(btn(t,fn,c));
  add('+ Nayi key',()=>run(async()=>{const d=await api('keys','POST');out.value=d.key;out.select()}),'primary');
  add('Copy',()=>{if(out.value)copyLink(out.value)});
  add('Sab keys band',()=>run(async()=>{await api('keys','DELETE');out.value='';toast('Saari keys band')}));
  const a=el('a','btn','📘 Docs');a.href='/docs';a.target='_blank';bar.append(a);
}
$('apiBtn').onclick=apiSheet;
const sign=path=>run(async()=>{try{await api(path,'POST',{user:$('user').value,password:$('pass').value});$('pass').value='';$('error').textContent='';load()}catch(e){$('error').textContent=e.message}});
$('auth').onsubmit=e=>{e.preventDefault();sign('login')};
$('register').onclick=()=>{if($('auth').reportValidity()) sign('register')};
async function setupGoogle(){
  const {firebase}=await (await fetch('/api/config')).json();
  if(!firebase) return;
  const base='https://www.gstatic.com/firebasejs/13.5.1/';
  const [{initializeApp},A]=await Promise.all([import(base+'firebase-app.js'),import(base+'firebase-auth.js')]);
  const auth=A.getAuth(initializeApp(firebase));
  await A.setPersistence(auth,A.inMemoryPersistence);
  $('google').hidden=false;
  $('google').onclick=async()=>{
    try{
      const result=await A.signInWithPopup(auth,new A.GoogleAuthProvider());
      await api('google','POST',{token:await result.user.getIdToken()});
      $('error').textContent=''; load();
    }catch(e){ if(e.code!=='auth/popup-closed-by-user') $('error').textContent=e.code==='auth/unauthorized-domain'?'Is website ka domain Firebase mein add karein':e.message }
  };
}
setupGoogle().catch(()=>{});
$('logout').onclick=()=>run(async()=>{await api('logout','POST');folder='';load()});
$('adminBtn').onclick=()=>run(async()=>{if($('admin').hidden) await showAdmin(); else load()});
$('theme').onclick=()=>{const l=document.documentElement.classList.toggle('light');try{localStorage.theme=l?'light':''}catch(e){}};
try{if(localStorage.theme==='light') document.documentElement.classList.add('light')}catch(e){}
$('picker').onchange=e=>{sendAll(e.target.files)};
['dragover','dragleave','drop'].forEach(n=>$('drop').addEventListener(n,e=>{e.preventDefault();$('drop').classList.toggle('over',n==='dragover');if(n==='drop')sendAll(e.dataTransfer.files)}));
$('search').oninput=render; $('sort').onchange=render;
$('mkdir').onclick=()=>ask('Naya folder (file daalne par save hoga)','',n=>{if(n.trim()){folder=(folder?folder+'/':'')+n.replace(/[\/\\]/g,'_').trim();kind='all';animate=true;render()}});
$('view').onclick=()=>{grid=!grid;try{localStorage.grid=grid?'1':''}catch(e){};animate=true;render()};
addEventListener('pointermove',e=>{const c=e.target.closest&&e.target.closest('.card');if(c){const r=c.getBoundingClientRect();c.style.setProperty('--mx',e.clientX-r.left+'px');c.style.setProperty('--my',e.clientY-r.top+'px')}});
document.querySelectorAll('.card,#hero').forEach((c,i)=>{c.classList.add('rise');c.style.setProperty('--i',i%5)});
$('import').onsubmit=e=>{e.preventDefault();run(async()=>{await api('import','POST',{url:$('url').value,folder});$('url').value='';pollJobs()})};
load();
</script>
</body>
</html>
"""


# ---------- security ----------
def sign(value):
    return hmac.new(SECRET_KEY.encode(), str(value).encode(), hashlib.sha256).hexdigest()[:32]


def same(a, b):
    return hmac.compare_digest(a.encode(), b.encode())


def hash_password(password, salt=None):
    salt = salt or secrets.token_hex(16)
    digest = hashlib.scrypt(password.encode(), salt=bytes.fromhex(salt), n=2 ** 14, r=8, p=1)
    return f"{salt}${digest.hex()}"


def secret_of(user):
    """Password badalte hi purane session band ho jate hain."""
    return ADMIN_PASSWORD if user == "admin" else db["users"].get(user, {}).get("pw", "")


def make_session(user):
    expiry = int(time.time()) + SESSION_SECONDS
    return f"{expiry}.{user}.{sign(f'session:{expiry}:{user}:{secret_of(user)}')}"


def bearer(request):
    value = request.headers.get("Authorization", "")
    return value[7:].strip() if value.startswith("Bearer ") else ""


def key_hash(key):
    return hashlib.sha256(key.encode()).hexdigest()


def current_user(request):
    key = bearer(request)
    if key:
        digest = key_hash(key)
        user = db.setdefault("keys", {}).get(digest)
        if not user or (user != "admin" and (user not in db["users"] or db["users"][user].get("blocked"))):
            fail(web.HTTPUnauthorized, "API key galat hai ya band ho chuki hai")
        minute = int(time.time() // 60)
        last, count = hits.get(digest, (minute, 0))
        count = count + 1 if last == minute else 1
        hits[digest] = (minute, count)
        if count > RATE_PER_MINUTE:
            fail(web.HTTPTooManyRequests, "Rate limit: thoda ruk kar try karein")
        return user
    parts = request.cookies.get("akg_session", "").split(".")
    if len(parts) == 3 and parts[0].isdigit() and int(parts[0]) > time.time():
        expiry, user, signature = parts
        known = user == "admin" or (user in db["users"] and not db["users"][user].get("blocked"))
        if known and same(signature, sign(f"session:{expiry}:{user}:{secret_of(user)}")):
            return user
    fail(web.HTTPUnauthorized, "Login karein")


def check_write(request):
    """CSRF se bachav: ye header sirf hamari apni website bhej sakti hai."""
    if not bearer(request) and request.headers.get("X-Requested-With") != "akg":
        fail(web.HTTPForbidden, "Request allowed nahi")


def need_admin(request):
    if bearer(request) or current_user(request) != "admin":
        fail(web.HTTPForbidden, "Sirf admin")


def need_ready():
    if not ready:
        fail(web.HTTPServiceUnavailable, "Telegram channel abhi connect nahi hua")


async def body(request):
    try:
        data = await request.json()
        assert isinstance(data, dict)
        return data
    except (ValueError, AssertionError):
        fail(web.HTTPBadRequest, "Galat request")


# ---------- metadata (Telegram caption mein) ----------
def clean_name(name):
    name = re.sub(r'[\x00-\x1f\x7f"\\/]', "_", str(name)).strip(" .")
    return name[-150:] or "file"


def clean_folder(path):
    parts = [clean_name(p) for p in str(path).split("/") if p.strip(" .")]
    return "/".join(parts)[:200]


def caption_of(info):
    meta = {"u": info["user"], "f": info["folder"], "n": info["name"], "v": info["v"], "s": info["star"]}
    return "akg:" + json.dumps(meta, ensure_ascii=False, separators=(",", ":"))


def new_info(user, folder, name):
    return {"user": user, "folder": clean_folder(folder), "name": clean_name(name), "v": 0, "star": 0}


def read_info(msg):
    media = msg and (msg.document or msg.video or msg.audio or msg.animation)
    if not media or getattr(media, "file_name", None) == DB_NAME:
        return None
    try:
        meta = json.loads(msg.caption[4:]) if (msg.caption or "").startswith("akg:") else {}
    except ValueError:
        meta = {}
    mime = getattr(media, "mime_type", None) or "application/octet-stream"
    name = clean_name(meta.get("n") or getattr(media, "file_name", None)
                      or f"file_{msg.id}{mimetypes.guess_extension(mime) or ''}")
    if mime == "application/octet-stream":
        mime = mimetypes.guess_type(name)[0] or mime
    return {"id": msg.id, "name": name, "size": media.file_size or 0, "mime": mime,
            "user": meta.get("u", "admin"), "folder": clean_folder(meta.get("f", "")),
            "v": int(meta.get("v", 0)), "star": 1 if meta.get("s") else 0}


def remember(msg):
    info = read_info(msg)
    if info:
        files[info["id"]] = info
    return info


def public(info):
    token = f"{info['id']}/{sign(str(info['id']) + ':' + str(info['v']))}"
    return {**info, "stream": f"{BASE_URL}/stream/{token}",
            "download": f"{BASE_URL}/dl/{token}", "watch": f"{BASE_URL}/watch/{token}"}


def used_by(user):
    return sum(f["size"] for f in files.values() if f["user"] == user)


def quota_of(user):
    return 0 if user == "admin" else db["users"][user]["quota"]  # 0 = unlimited


def reserve(user, amount):
    """Check aur reserve ke beech koi await nahi, isliye do uploads quota paar nahi kar sakte."""
    quota = quota_of(user)
    if quota and used_by(user) + reserved.get(user, 0) + amount > quota:
        fail(web.HTTPForbidden, "Storage quota poora ho gaya")
    reserved[user] = reserved.get(user, 0) + amount


def release(user, amount):
    reserved[user] = max(0, reserved.get(user, 0) - amount)


# ---------- users database (channel mein pinned file) ----------
async def load_db():
    global db_message
    pinned = (await bot.get_chat(BIN_CHANNEL)).pinned_message
    if pinned and pinned.document and pinned.document.file_name == DB_NAME:
        data = await bot.download_media(pinned, in_memory=True)
        db.update(json.loads(bytes(data.getbuffer())))
        db_message = pinned.id


async def save_db():
    global db_message
    async with db_lock:
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / DB_NAME
            path.write_text(json.dumps(db))
            if db_message:
                await bot.edit_message_media(BIN_CHANNEL, db_message, InputMediaDocument(str(path)))
            else:
                msg = await bot.send_document(BIN_CHANNEL, str(path), force_document=True)
                await msg.pin()
                db_message = msg.id


async def load_index():
    marker = await bot.send_message(BIN_CHANNEL, "index refresh")
    last = marker.id
    await marker.delete()
    for start in range(1, last, 200):
        for msg in await bot.get_messages(BIN_CHANNEL, list(range(start, min(start + 200, last)))):
            remember(msg)
        await asyncio.sleep(0.5)


async def connect_channel():
    """Channel na mile to server band nahi hota; har 30 second mein dobara koshish karta hai."""
    global ready
    while not ready:
        try:
            await load_db()
            await load_index()
            ready = True
            log.info("Index ready: %d files, %d users", len(files), len(db["users"]))
        except Exception as error:
            log.error("Channel connect nahi hua (%s). Bot ko channel %s mein admin banayein.", error, BIN_CHANNEL)
            await asyncio.sleep(30)


# ---------- accounts ----------
async def home(request):
    return web.Response(text=HOME_PAGE, content_type="text/html")


async def logo(request):
    return web.Response(body=LOGO, content_type="image/png", headers={"Cache-Control": "public, max-age=86400"})


async def health(request):
    return web.json_response({"status": "ok", "telegram_ready": ready, "files": len(files)})


def session_response(user):
    response = web.json_response({"ok": True})
    response.set_cookie("akg_session", make_session(user), max_age=SESSION_SECONDS, httponly=True,
                        samesite="Strict", secure=BASE_URL.startswith("https"))
    return response


async def login(request):
    check_write(request)
    data = await body(request)
    user = str(data.get("user", "")).strip().lower()[:100]
    if ADMIN_EMAIL and user == ADMIN_EMAIL:
        user = "admin"
    password = str(data.get("password", ""))[:200]
    count, last = failures.get(user, (0, 0))
    if count >= 5 and time.time() - last < 300:
        fail(web.HTTPTooManyRequests, "Bahut galat koshish. 5 minute baad try karein.")
    if user == "admin":
        ok = same(password, ADMIN_PASSWORD)
    else:
        stored = db["users"].get(user, {}).get("pw")
        ok = bool(stored) and same(hash_password(password, stored.split("$")[0]), stored)
    if not ok:
        if len(failures) > 1000:
            failures.clear()
        failures[user] = (count + 1, time.time())
        await asyncio.sleep(1)
        fail(web.HTTPUnauthorized, "Username ya password galat hai")
    if user != "admin" and db["users"][user].get("blocked"):
        fail(web.HTTPForbidden, "Account block hai")
    failures.pop(user, None)
    return session_response(user)


async def register(request):
    check_write(request)
    need_ready()
    if not db["registration"]:
        fail(web.HTTPForbidden, "Registration band hai. Admin se account on karwayein.")
    data = await body(request)
    user = str(data.get("user", "")).strip().lower()
    password = str(data.get("password", ""))
    if not re.fullmatch(r"[a-z0-9_]{3,20}", user):
        fail(web.HTTPBadRequest, "Username 3-20 akshar: a-z, 0-9, _")
    if not 8 <= len(password) <= 200:
        fail(web.HTTPBadRequest, "Password kam se kam 8 akshar ka ho")
    if user == "admin" or user in db["users"]:
        fail(web.HTTPConflict, "Username pehle se hai")
    if len(db["users"]) >= 500:
        fail(web.HTTPForbidden, "User limit poori ho gayi")
    db["users"][user] = {"pw": hash_password(password), "quota": DEFAULT_QUOTA, "blocked": False}
    await save_db()
    return session_response(user)


async def logout(request):
    check_write(request)
    response = web.json_response({"ok": True})
    response.del_cookie("akg_session")
    return response


async def me(request):
    user = current_user(request)
    return web.json_response({"user": user, "admin": user == "admin", "ready": ready,
                              "email": db["users"].get(user, {}).get("email", ""),
                              "used": used_by(user), "quota": quota_of(user)})


async def admin_info(request):
    need_admin(request)
    users = [{"name": n, "email": u.get("email", ""), "quota": u["quota"], "blocked": u["blocked"], "used": used_by(n)}
             for n, u in sorted(db["users"].items())]
    return web.json_response({"users": users, "registration": db["registration"], "files": len(files),
                              "used": sum(f["size"] for f in files.values())})


async def admin_update(request):
    check_write(request)
    need_admin(request)
    need_ready()
    data = await body(request)
    if "registration" in data:
        db["registration"] = bool(data["registration"])
    if "user" in data:
        record = db["users"].get(str(data["user"]))
        if not record:
            fail(web.HTTPNotFound, "User nahi mila")
        if "blocked" in data:
            record["blocked"] = bool(data["blocked"])
        if "quota_gb" in data:
            try:
                quota = int(float(data["quota_gb"]) * GB)
            except (TypeError, ValueError, OverflowError):
                fail(web.HTTPBadRequest, "Galat quota")
            record["quota"] = max(1, quota)
    await save_db()
    return web.json_response({"ok": True})


# ---------- Google login (Firebase) ----------
async def config(request):
    return web.json_response({"firebase": FIREBASE if all(FIREBASE.values()) else None})


async def firebase_account(token):
    """Google se token check karwata hai; sirf hamare Firebase project ke token chalte hain."""
    url = "https://identitytoolkit.googleapis.com/v1/accounts:lookup"
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as session:
        async with session.post(url, params={"key": FIREBASE["apiKey"]}, json={"idToken": token}) as response:
            data = await response.json()
            if response.status != 200 or not data.get("users"):
                return None
            return data["users"][0]


async def google_login(request):
    check_write(request)
    need_ready()
    if not all(FIREBASE.values()):
        fail(web.HTTPNotFound, "Google login set nahi hai")
    token = str((await body(request)).get("token", ""))[:5000]
    account = await firebase_account(token) if token else None
    google = account and any(p.get("providerId") == "google.com" for p in account.get("providerUserInfo", []))
    if not google or not account.get("emailVerified") or account.get("disabled"):
        fail(web.HTTPUnauthorized, "Google login verify nahi hua")
    if ADMIN_EMAIL and str(account.get("email", "")).lower() == ADMIN_EMAIL:
        return session_response("admin")
    user = "g_" + hashlib.sha256(account["localId"].encode()).hexdigest()[:16]
    record = db["users"].get(user)
    if not record:
        if not db["registration"]:
            fail(web.HTTPForbidden, "Naye account band hain. Admin se registration ON karwayein.")
        if len(db["users"]) >= 500:
            fail(web.HTTPForbidden, "User limit poori ho gayi")
        db["users"][user] = {"pw": hash_password(secrets.token_hex(32)), "quota": DEFAULT_QUOTA,
                             "blocked": False, "email": str(account.get("email", ""))[:100]}
        await save_db()
    elif record.get("blocked"):
        fail(web.HTTPForbidden, "Account block hai")
    return session_response(user)


# ---------- files ----------
def owned(request, user):
    info = files.get(int(request.match_info["id"]))
    if not info or (user != "admin" and info["user"] != user):
        fail(web.HTTPNotFound, "File nahi mili")
    return info


async def list_files(request):
    user = current_user(request)
    return web.json_response([public(f) for f in files.values() if f["user"] == user])


async def store(path, info):
    msg = await bot.send_document(BIN_CHANNEL, str(path), file_name=info["name"], caption=caption_of(info),
                                  parse_mode=enums.ParseMode.DISABLED, force_document=True)
    saved = remember(msg)
    if not saved:
        fail(web.HTTPBadGateway, "Telegram ne file save nahi ki")
    return saved


async def body_parts(request):
    """Raw body aur multipart form (curl -F) dono se file ke tukde deta hai."""
    if request.headers.get("Content-Type", "").startswith("multipart/"):
        part = await (await request.multipart()).next()
        if not part or not part.filename:
            fail(web.HTTPBadRequest, "Form mein pehla field file hona chahiye")
        yield part.filename
        while chunk := await part.read_chunk(CHUNK):
            yield chunk
    else:
        yield unquote(request.headers.get("X-File-Name", "")) or request.query.get("name", "file")
        async for chunk in request.content.iter_chunked(CHUNK):
            yield chunk


async def upload(request):
    check_write(request)
    user = current_user(request)
    need_ready()
    held = size = 0
    try:
        async with transfers:
            with tempfile.TemporaryDirectory() as folder:
                path = Path(folder) / "upload.bin"
                parts = body_parts(request)
                name = await parts.__anext__()
                with path.open("wb") as out:
                    async for chunk in parts:
                        size += len(chunk)
                        if size > MAX_FILE:
                            fail(web.HTTPForbidden, "File 2 GB se badi hai")
                        reserve(user, len(chunk))
                        held += len(chunk)
                        out.write(chunk)
                expected = request.content_length
                raw = not request.headers.get("Content-Type", "").startswith("multipart/")
                if not size or (raw and expected and size != expected):
                    fail(web.HTTPBadRequest, "File khali ya adhoori hai")
                saved = await store(path, new_info(user, request.query.get("folder", ""), name))
    finally:
        release(user, held)
    return web.json_response(public(saved))


def drop_session(sid):
    session = sessions.pop(sid, None)
    if session:
        release(session["user"], session["size"])
        session["dir"].cleanup()


def get_session(request, user):
    session = sessions.get(request.match_info["sid"])
    if not session or session["user"] != user:
        fail(web.HTTPNotFound, "Upload session nahi mila")
    session["seen"] = time.time()
    return session


def session_view(sid, session):
    return {"id": sid, "part_size": PART, "parts": session["count"], "done": sorted(session["done"])}


async def upload_init(request):
    check_write(request)
    user = current_user(request)
    need_ready()
    for sid in [k for k, v in sessions.items() if time.time() - v["seen"] > 3600 and not v["busy"]]:
        drop_session(sid)
    data = await body(request)
    size = data.get("size")
    if not isinstance(size, int) or not 0 < size <= MAX_FILE:
        fail(web.HTTPBadRequest, "size 1 byte se 2 GB ke beech ho")
    if sum(1 for v in sessions.values() if v["user"] == user) >= 3 or len(sessions) >= 10:
        fail(web.HTTPTooManyRequests, "Bahut saare upload adhoore hain")
    reserve(user, size)
    sid = secrets.token_hex(16)
    sessions[sid] = {"user": user, "size": size, "count": (size + PART - 1) // PART, "done": set(), "busy": False,
                     "name": str(data.get("name", "file")), "folder": str(data.get("folder", "")),
                     "dir": tempfile.TemporaryDirectory(), "seen": time.time()}
    return web.json_response(session_view(sid, sessions[sid]))


async def upload_part(request):
    check_write(request)
    user = current_user(request)
    session = get_session(request, user)
    index = int(request.match_info["index"])
    if index >= session["count"] or session["busy"]:
        fail(web.HTTPBadRequest, "Galat part")
    expected = min(PART, session["size"] - index * PART)
    data = bytearray()
    async for chunk in request.content.iter_chunked(CHUNK):
        data += chunk
        if len(data) > expected:
            break
    if len(data) != expected:
        fail(web.HTTPBadRequest, "Part ka size galat hai")
    if request.match_info["sid"] not in sessions:
        fail(web.HTTPNotFound, "Upload cancel ho gaya")
    path = Path(session["dir"].name) / "upload.bin"
    with path.open("r+b" if path.exists() else "w+b") as out:  # beech mein await nahi
        out.seek(index * PART)
        out.write(data)
    session["done"].add(index)
    return web.json_response({"ok": True, "received": len(session["done"])})


async def upload_status(request):
    user = current_user(request)
    return web.json_response(session_view(request.match_info["sid"], get_session(request, user)))


async def upload_complete(request):
    check_write(request)
    user = current_user(request)
    need_ready()
    session = get_session(request, user)
    if len(session["done"]) != session["count"] or session["busy"]:
        fail(web.HTTPConflict, "Abhi saare part nahi aaye")
    session["busy"] = True
    try:
        async with transfers:
            saved = await store(Path(session["dir"].name) / "upload.bin",
                                new_info(user, session["folder"], session["name"]))
    finally:
        session["busy"] = False
    drop_session(request.match_info["sid"])
    return web.json_response(public(saved))


async def upload_cancel(request):
    check_write(request)
    user = current_user(request)
    if get_session(request, user)["busy"]:
        fail(web.HTTPConflict, "Telegram par bhej rahe hain")
    drop_session(request.match_info["sid"])
    return web.json_response({"ok": True})


async def get_file(request):
    user = current_user(request)
    return web.json_response(public(owned(request, user)))


# ---------- API keys, manage, docs ----------
def cookie_user(request):
    if bearer(request):
        fail(web.HTTPForbidden, "Ye sirf website se hota hai")
    return current_user(request)


async def create_key(request):
    check_write(request)
    user = cookie_user(request)
    need_ready()
    keys = db.setdefault("keys", {})
    if sum(1 for u in keys.values() if u == user) >= 5:
        fail(web.HTTPForbidden, "5 keys ho chuki hain. Pehle purani band karein.")
    key = "akg_" + secrets.token_urlsafe(32)
    keys[key_hash(key)] = user
    await save_db()
    return web.json_response({"key": key, "base_url": BASE_URL + "/api/v1"})


async def revoke_keys(request):
    check_write(request)
    user = cookie_user(request)
    need_ready()
    db["keys"] = {k: u for k, u in db.get("keys", {}).items() if u != user}
    await save_db()
    return web.json_response({"ok": True})


async def admin_files(request):
    need_admin(request)
    return web.json_response([public(f) for f in sorted(files.values(), key=lambda f: -f["id"])[:500]])


async def admin_delete_user(request):
    check_write(request)
    need_admin(request)
    need_ready()
    user = request.match_info["user"]
    if user not in db["users"]:
        fail(web.HTTPNotFound, "User nahi mila")
    del db["users"][user]
    db["keys"] = {k: u for k, u in db.get("keys", {}).items() if u != user}
    ids = [i for i, f in files.items() if f["user"] == user]
    for start in range(0, len(ids), 100):
        await bot.delete_messages(BIN_CHANNEL, ids[start:start + 100])
    for i in ids:
        files.pop(i, None)
    await save_db()
    return web.json_response({"ok": True, "deleted_files": len(ids)})


async def docs(request):
    base = html.escape(BASE_URL + "/api/v1")
    return web.Response(content_type="text/html", text=DOCS_PAGE.replace("{base}", base))


@web.middleware
async def cors(request, handler):
    """API v1 kisi bhi website se chal sakta hai; cookie nahi, sirf API key."""
    if not request.path.startswith("/api/v1/"):
        return await handler(request)
    headers = {"Access-Control-Allow-Origin": "*",
               "Access-Control-Allow-Headers": "Authorization, Content-Type, X-File-Name",
               "Access-Control-Allow-Methods": "GET, POST, PUT, PATCH, DELETE, OPTIONS"}
    if request.method == "OPTIONS":
        return web.Response(status=204, headers=headers)
    try:
        response = await handler(request)
    except web.HTTPException as error:
        response = web.json_response({"error": error.text}, status=error.status)
    response.headers.update(headers)
    return response


async def update_file(request):
    check_write(request)
    user = current_user(request)
    need_ready()
    info = dict(owned(request, user))
    data = await body(request)
    if "name" in data:
        info["name"] = clean_name(data["name"])
    if "folder" in data:
        info["folder"] = clean_folder(data["folder"])
    if "star" in data:
        info["star"] = 1 if data["star"] else 0
    if data.get("revoke"):
        info["v"] += 1
    await bot.edit_message_caption(BIN_CHANNEL, info["id"], caption_of(info), parse_mode=enums.ParseMode.DISABLED)
    files[info["id"]] = info
    return web.json_response(public(info))


async def delete_file(request):
    check_write(request)
    user = current_user(request)
    need_ready()
    info = owned(request, user)
    await bot.delete_messages(BIN_CHANNEL, info["id"])
    files.pop(info["id"], None)
    return web.json_response({"ok": True})


# ---------- URL import (SSRF protection ke saath) ----------
def public_ip(address):
    ip = ipaddress.ip_address(address.split("%")[0])
    mapped = getattr(ip, "ipv4_mapped", None)
    ip = mapped or ip
    return ip.is_global and not ip.is_multicast


class SafeResolver(ThreadedResolver):
    """Jis IP se connect hoga wahi check hota hai, isliye DNS badalne ki chaal nahi chalti."""
    async def resolve(self, host, port=0, family=socket.AF_INET):
        results = await super().resolve(host, port, family)
        if not results or not all(public_ip(r["host"]) for r in results):
            raise OSError("Ye address allowed nahi hai")
        return results


def check_url(url):
    try:
        parts = urlsplit(url)
        port = parts.port
    except ValueError:
        raise ValueError("Galat URL")
    if parts.scheme not in ("http", "https") or not parts.hostname or parts.username or port not in (None, 80, 443):
        raise ValueError("Sirf normal http/https link chalega")
    try:
        literal = ipaddress.ip_address(parts.hostname)
    except ValueError:
        return url  # naam hai; SafeResolver check karega
    if not public_ip(str(literal)):
        raise ValueError("Ye address allowed nahi hai")
    return url


async def run_import(job, url, folder):
    user, held = job["user"], 0
    try:
        connector = aiohttp.TCPConnector(resolver=SafeResolver(), use_dns_cache=False)
        timeout = aiohttp.ClientTimeout(total=3600, connect=20, sock_read=60)
        async with transfers, aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
            for _ in range(5):
                async with session.get(check_url(url), allow_redirects=False) as response:
                    if response.status in (301, 302, 303, 307, 308):
                        url = urljoin(url, response.headers.get("Location", ""))
                        continue
                    if response.status != 200:
                        raise ValueError(f"Server ne {response.status} diya")
                    named = response.content_disposition and response.content_disposition.filename
                    job["name"] = clean_name(named or unquote(urlsplit(url).path.rsplit("/", 1)[-1]) or "download")
                    job["total"] = response.content_length or 0
                    if job["total"] > MAX_FILE:
                        raise ValueError("File 2 GB se badi hai")
                    with tempfile.TemporaryDirectory() as tmp:
                        path = Path(tmp) / "import.bin"
                        with path.open("wb") as out:
                            async for part in response.content.iter_chunked(CHUNK):
                                job["done"] += len(part)
                                if job["done"] > MAX_FILE:
                                    raise ValueError("File 2 GB se badi hai")
                                reserve(user, len(part))
                                held += len(part)
                                out.write(part)
                        if not job["done"]:
                            raise ValueError("Khali file")
                        job["status"] = "uploading"
                        await store(path, new_info(user, folder, job["name"]))
                    job["status"] = "complete"
                    return
            raise ValueError("Bahut zyada redirect")
    except asyncio.CancelledError:
        job["status"] = "cancelled"
    except web.HTTPException as error:
        job["status"] = f"failed: {error.text}"
    except Exception as error:
        log.warning("Import fail: %s", error)
        job["status"] = f"failed: {error}" if isinstance(error, ValueError) else "failed: link se download nahi hua"
    finally:
        release(user, held)


def job_view(job):
    return {k: job[k] for k in ("id", "name", "status", "done", "total")} | {"running": not job["task"].done()}


async def create_import(request):
    check_write(request)
    user = current_user(request)
    need_ready()
    data = await body(request)
    try:
        url = check_url(str(data.get("url", "")).strip())
    except ValueError as error:
        fail(web.HTTPBadRequest, str(error))
    if sum(1 for j in jobs.values() if j["user"] == user and not j["task"].done()) >= 2:
        fail(web.HTTPTooManyRequests, "Ek saath 2 hi import")
    old = [k for k, j in jobs.items() if j["user"] == user and j["task"].done()]
    for key in old[:-4]:
        del jobs[key]
    job = {"id": secrets.token_hex(8), "user": user, "name": "import", "status": "downloading", "done": 0, "total": 0}
    job["task"] = asyncio.create_task(run_import(job, url, str(data.get("folder", ""))))
    jobs[job["id"]] = job
    return web.json_response(job_view(job))


async def list_imports(request):
    user = current_user(request)
    return web.json_response([job_view(j) for j in jobs.values() if j["user"] == user])


async def cancel_import(request):
    check_write(request)
    user = current_user(request)
    job = jobs.get(request.match_info["job"])
    if not job or job["user"] != user:
        fail(web.HTTPNotFound, "Import nahi mila")
    job["task"].cancel()
    return web.json_response({"ok": True})


# ---------- streaming ----------
def check_link(request):
    info = files.get(int(request.match_info["id"]))
    if not info or not same(request.match_info["sig"], sign(str(info["id"]) + ":" + str(info["v"]))):
        fail(web.HTTPNotFound, "Link galat hai ya band ho chuka hai")
    if db["users"].get(info["user"], {}).get("blocked"):
        fail(web.HTTPForbidden, "Ye account block hai")
    return info


def parse_range(header, size):
    """(start, end, partial) deta hai; galat range par 416."""
    match = re.fullmatch(r"bytes=(\d*)-(\d*)", header or "")
    if not match or match.groups() == ("", ""):
        return 0, size - 1, False
    first, last = match.groups()
    if first:
        start, end = int(first), min(int(last) if last else size - 1, size - 1)
    else:
        start, end = max(size - int(last), 0), size - 1
    if start > end:
        raise web.HTTPRequestRangeNotSatisfiable(headers={"Content-Range": f"bytes */{size}"})
    return start, end, True


async def serve(request, attachment):
    info = check_link(request)
    size, mime = info["size"], info["mime"]
    start, end, partial = parse_range(request.headers.get("Range"), size)
    # HTML/SVG jaisi files browser mein chalne nahi denge
    if not (mime.startswith(("video/", "audio/", "image/")) and "svg" not in mime) and mime != "application/pdf":
        attachment = True
    kind = "attachment" if attachment else "inline"
    headers = {
        "Content-Type": mime,
        "Content-Length": str(end - start + 1),
        "Accept-Ranges": "bytes",
        "X-Content-Type-Options": "nosniff",
        "Content-Disposition": f"{kind}; filename*=UTF-8''{quote(info['name'], safe='')}",
    }
    if partial:
        headers["Content-Range"] = f"bytes {start}-{end}/{size}"
    status = 206 if partial else 200
    if request.method == "HEAD":
        return web.Response(status=status, headers=headers)

    msg = await bot.get_messages(BIN_CHANNEL, info["id"])
    response = web.StreamResponse(status=status, headers=headers)
    await response.prepare(request)
    skip, left = start % CHUNK, end - start + 1
    first = start // CHUNK
    try:
        async for chunk in bot.stream_media(msg, offset=first, limit=end // CHUNK - first + 1):
            chunk = chunk[skip:skip + left]
            skip = 0
            await response.write(chunk)
            left -= len(chunk)
            if left <= 0:
                break
    except ConnectionResetError:
        pass
    return response


async def stream(request):
    return await serve(request, False)


async def download(request):
    return await serve(request, True)


async def watch(request):
    info = public(check_link(request))
    name = html.escape(info["name"])
    tag = "audio" if info["mime"].startswith("audio/") else "video"
    return web.Response(content_type="text/html", text=f"""<!doctype html><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>{name} · AKG CLOUD</title>
<body style="margin:0;background:#080b14;color:#eef;font-family:system-ui;padding:20px;max-width:960px;margin:auto">
<h2 style="word-break:break-all">{name}</h2>
<{tag} controls playsinline style="width:100%;border-radius:16px" src="{info['stream']}"></{tag}>
<p><a style="color:#8ab4ff" href="{info['download']}">Download</a></p>""")


# ---------- bot ----------
async def on_message(client, message):
    user = message.from_user.id if message.from_user else 0
    if user not in ALLOWED_USERS:
        await message.reply_text(f"Access nahi hai. Aapki ID: {user}\nIse ALLOWED_USERS mein daalein.")
        return
    media = message.document or message.video or message.audio or message.animation
    if not media or not ready:
        await message.reply_text("File bhejiye." if ready else "Channel abhi connect nahi hua.")
        return
    info = new_info("admin", "Telegram", getattr(media, "file_name", None) or f"telegram_{message.id}")
    saved = public(remember(await message.copy(BIN_CHANNEL, caption=caption_of(info),
                                               parse_mode=enums.ParseMode.DISABLED)))
    await message.reply_text(f"{saved['name']}\n\nWatch: {saved['watch']}\n\nDownload: {saved['download']}",
                             disable_web_page_preview=True)


def make_app():
    app = web.Application(middlewares=[cors])
    api = "/api/v1"
    app.add_routes([
        web.get("/docs", docs), web.post("/api/keys", create_key), web.delete("/api/keys", revoke_keys),
        web.get("/api/admin/files", admin_files), web.delete("/api/admin/users/{user}", admin_delete_user),
        web.get(api + "/me", me), web.get(api + "/files", list_files), web.post(api + "/files", upload),
        web.put(api + "/files", upload), web.get(api + r"/files/{id:\d+}", get_file),
        web.patch(api + r"/files/{id:\d+}", update_file), web.delete(api + r"/files/{id:\d+}", delete_file),
        web.post(api + "/upload/init", upload_init), web.get(api + "/upload/{sid}", upload_status),
        web.put(api + r"/upload/{sid}/{index:\d+}", upload_part),
        web.post(api + "/upload/{sid}/complete", upload_complete), web.delete(api + "/upload/{sid}", upload_cancel),
        web.get(api + "/import", list_imports), web.post(api + "/import", create_import),
        web.delete(api + "/import/{job}", cancel_import),
    ])
    app.router.add_route("OPTIONS", api + "/{tail:.*}", health)
    app.add_routes([
        web.get("/", home), web.get("/health", health), web.get("/logo.png", logo),
        web.post("/api/login", login), web.post("/api/register", register),
        web.get("/api/config", config), web.post("/api/google", google_login), web.post("/api/logout", logout),
        web.get("/api/me", me), web.get("/api/admin", admin_info), web.patch("/api/admin", admin_update),
        web.get("/api/files", list_files), web.put("/api/upload", upload),
        web.patch(r"/api/files/{id:\d+}", update_file), web.delete(r"/api/files/{id:\d+}", delete_file),
        web.get("/api/import", list_imports), web.post("/api/import", create_import),
        web.delete("/api/import/{job}", cancel_import),
        web.get(r"/stream/{id:\d+}/{sig}", stream), web.get(r"/dl/{id:\d+}/{sig}", download),
        web.get(r"/watch/{id:\d+}/{sig}", watch),
    ])
    return app


async def main():
    global bot
    missing = [n for n in ("API_ID", "API_HASH", "BOT_TOKEN", "BIN_CHANNEL", "SECRET_KEY", "ADMIN_PASSWORD")
               if not env(n)]
    if missing:
        raise SystemExit("Ye environment variables set karein: " + ", ".join(missing))
    bot = Client("akg_host", api_id=API_ID, api_hash=API_HASH, bot_token=BOT_TOKEN,
                 in_memory=True, max_concurrent_transmissions=8)
    bot.add_handler(MessageHandler(on_message, filters.private))
    runner = web.AppRunner(make_app(), access_log=None)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", PORT).start()
    log.info("Server chal raha hai, port %s", PORT)
    await bot.start()
    connector = asyncio.create_task(connect_channel())
    await idle()
    connector.cancel()
    await runner.cleanup()
    await bot.stop()


if __name__ == "__main__":
    # Pyrogram client ko usi event loop par banana padta hai jis par wo chalta hai
    asyncio.run(main())
