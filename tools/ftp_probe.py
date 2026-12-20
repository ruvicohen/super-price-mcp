"""Diagnose the publishedprices server (Rami Levy, Osher Ad, Yohananof, ...).

python tools/ftp_probe.py osherad RamiLevi
"""
import re
import sys
from ftplib import FTP_TLS

import requests

HOST = "url.retail.publishedprices.co.il"

for user in sys.argv[1:] or ["osherad"]:
    print(f"=== {user}", flush=True)
    try:
        ftp = FTP_TLS(HOST, user, "", timeout=60)
        ftp.trust_server_pasv_ipv4_address = True
        ftp.prot_p()
        print("pwd:", ftp.pwd())
        lines = []
        ftp.retrlines("LIST", lines.append)
        print("LIST", len(lines), lines[:3])
        print("NLST", len(ftp.nlst()))
        ftp.quit()
    except Exception as exc:  # noqa: BLE001
        print("FTP FAILED:", type(exc).__name__, exc)
    try:
        s = requests.Session()
        s.verify = False  # the site's certificate does not match its host name
        requests.packages.urllib3.disable_warnings()
        r = s.get(f"https://{HOST}/login", timeout=60)
        print("web login page:", r.status_code, len(r.text))
        csrf = re.search(r'name="csrftoken"\s+content="([^"]+)"', r.text)
        token = csrf.group(1) if csrf else ""
        r = s.post(f"https://{HOST}/login/user",
                   data={"username": user, "password": "", "csrftoken": token}, timeout=60)
        print("web login:", r.status_code, r.url)
        csrf = re.search(r'name="csrftoken"\s+content="([^"]+)"', r.text)
        token = csrf.group(1) if csrf else token
        r = s.post(f"https://{HOST}/file/json/dir",
                   data={"iDisplayLength": 100000, "sSearch": "", "csrftoken": token, "cd": "/"},
                   timeout=120)
        data = r.json() if r.headers.get("content-type", "").startswith("application/json") else {}
        rows = data.get("aaData", [])
        print("web dir:", r.status_code, r.headers.get("content-type"), len(rows),
              [x.get("fname") for x in rows[:3]], [x.get("fname") for x in rows[-2:]])
        if not rows:
            print("body:", r.text[:300])
        import ssl, socket
        ctx = ssl.create_default_context(); ctx.check_hostname = False; ctx.verify_mode = ssl.CERT_NONE
        with ctx.wrap_socket(socket.create_connection((HOST, 443), 20), server_hostname=HOST) as so:
            cert = so.getpeercert(binary_form=True)
        print("cert bytes", len(cert), "subject hint:", re.findall(rb"[a-z0-9*.-]+\.co\.il|[a-z0-9*.-]+\.com", cert)[:5])
    except Exception as exc:  # noqa: BLE001
        print("WEB FAILED:", type(exc).__name__, exc)
