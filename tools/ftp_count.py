"""How many files each publishedprices user has right now, and the newest.

Run hourly for a day to learn when each chain publishes.
"""
import datetime
import sys
from ftplib import FTP_TLS

HOSTS = ["url.retail.publishedprices.co.il", "url.publishedprices.co.il"]
USERS = sys.argv[1:] or ["RamiLevi", "osherad", "yohananof", "Keshet", "TivTaam", "doralon",
                         "politzer", "SalachD", "freshmarket"]
print("now (UTC):", datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="minutes"))
for HOST, user in [(h, u) for h in HOSTS for u in USERS]:
    try:
        ftp = FTP_TLS(HOST, user, "", timeout=60)
        ftp.trust_server_pasv_ipv4_address = True
        ftp.prot_p()
        names = ftp.nlst()
        ftp.quit()
        price = [n for n in names if n.startswith("PriceFull")]
        print(f"{HOST[:9]} {user:12} files={len(names):5} pricefull={len(price):4} "
              f"newest={max(names, key=lambda n: n.split('-')[-1]) if names else '-'}")
        stores = sorted(n for n in names if n.lower().startswith("store"))
        print("    stores files:", len(stores), stores[-4:])
    except Exception as exc:  # noqa: BLE001
        print(f"{HOST[:9]} {user:12} FAILED {type(exc).__name__}: {exc}")
