"""Diagnose the publishedprices FTP (used by Rami Levy, Osher Ad, Yohananof...).

python tools/ftp_probe.py osherad RamiLevi
"""
import sys
from ftplib import FTP_TLS

HOST = "url.retail.publishedprices.co.il"

for user in sys.argv[1:] or ["osherad"]:
    for prot_p in (False, True):
        print(f"--- user={user} prot_p={prot_p}", flush=True)
        try:
            ftp = FTP_TLS(HOST, user, "", timeout=60)
            ftp.trust_server_pasv_ipv4_address = True
            print("welcome:", ftp.getwelcome()[:200])
            if prot_p:
                ftp.prot_p()
            try:
                names = [n for n, _ in ftp.mlsd()]
                print("MLSD", len(names), names[:3], names[-3:])
            except Exception as exc:  # noqa: BLE001
                print("MLSD failed:", type(exc).__name__, exc)
                names = ftp.nlst()
                print("NLST", len(names), names[:3], names[-3:])
            ftp.quit()
        except Exception as exc:  # noqa: BLE001
            print("FAILED:", type(exc).__name__, exc)
