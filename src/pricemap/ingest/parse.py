"""Parse price-transparency XML files (PriceFull / Stores).

Every chain publishes the same fields under the Israeli price transparency
regulations, but tag casing, nesting and namespaces differ between chains.
The parser matches tags by lower-cased local name and treats any element that
holds an item code and a price as one item, so it works across formats.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Iterator

from lxml import etree

ITEM_ALIASES = {
    "itemcode": "item_code",
    "itemname": "item_name",
    "itemnm": "item_name",
    "manufacturername": "manufacturer",
    "manufacturename": "manufacturer",
    "quantity": "quantity",
    "qtyinpackage": "qty_in_package",
    "unitqty": "unit_qty",
    "unitofmeasure": "unit_of_measure",
    "unitmeasure": "unit_of_measure",
    "bisweighted": "is_weighted",
    "itemprice": "price",
    "unitofmeasureprice": "unit_price",
    "priceupdatedate": "price_updated_at",
    "priceupdatetime": "price_updated_at",
}

STORE_ALIASES = {
    "storeid": "store_id",
    "storename": "name",
    "address": "address",
    "city": "city",
    "zipcode": "zip_code",
    "subchainname": "sub_chain",
    "chainid": "chain_id",
    "chainname": "chain_name",
}


@dataclass
class PriceRow:
    item_code: str
    price: Decimal
    item_name: str | None = None
    manufacturer: str | None = None
    quantity: Decimal | None = None
    unit_qty: str | None = None
    unit_of_measure: str | None = None
    is_weighted: bool | None = None
    unit_price: Decimal | None = None
    price_updated_at: datetime | None = None


@dataclass
class PriceFile:
    chain_id: str | None
    store_id: int | None
    items: list[PriceRow] = field(default_factory=list)


@dataclass
class StoreRow:
    chain_id: str | None
    store_id: int
    name: str | None = None
    sub_chain: str | None = None
    address: str | None = None
    city: str | None = None
    zip_code: str | None = None


def _local(tag) -> str:
    if not isinstance(tag, str):
        return ""
    return etree.QName(tag).localname.lower()


def _text(el) -> str | None:
    if el.text is None:
        return None
    value = el.text.strip()
    return value or None


def _decimal(value: str | None) -> Decimal | None:
    if value is None:
        return None
    try:
        return Decimal(value.replace(",", ""))
    except InvalidOperation:
        return None


def _int(value: str | None) -> int | None:
    if value is None:
        return None
    digits = re.sub(r"\D", "", value)
    return int(digits) if digits else None


def _bool(value: str | None) -> bool | None:
    if value is None:
        return None
    return value.strip().lower() in {"1", "true", "yes"}


_DATE_FORMATS = (
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%dT%H:%M:%S.%f",
    "%Y/%m/%d %H:%M:%S",
    "%d/%m/%Y %H:%M:%S",
    "%Y-%m-%d",
)


def _datetime(value: str | None) -> datetime | None:
    if not value:
        return None
    for fmt in _DATE_FORMATS:
        try:
            return datetime.strptime(value, fmt)
        except ValueError:
            continue
    return None


def _iterparse(path: Path):
    return etree.iterparse(
        str(path), events=("end",), recover=True, huge_tree=True, remove_blank_text=True
    )


def _children(el) -> dict[str, str | None]:
    return {_local(child.tag): _text(child) for child in el if len(child) == 0}


def parse_price_file(path: str | Path) -> PriceFile:
    """Parse a PriceFull/Price file into its chain, store and items."""
    chain_id = None
    store_id = None
    items: list[PriceRow] = []
    for _, el in _iterparse(Path(path)):
        name = _local(el.tag)
        if len(el) == 0:
            if name == "chainid" and chain_id is None:
                chain_id = _text(el)
            elif name == "storeid" and store_id is None:
                store_id = _int(_text(el))
            continue
        kids = _children(el)
        if "itemcode" in kids and "itemprice" in kids:
            row = _price_row(kids)
            if row is not None:
                items.append(row)
            el.clear()
    return PriceFile(chain_id=chain_id, store_id=store_id, items=items)


def _price_row(kids: dict[str, str | None]) -> PriceRow | None:
    values = {ITEM_ALIASES[k]: v for k, v in kids.items() if k in ITEM_ALIASES}
    code = values.get("item_code")
    price = _decimal(values.get("price"))
    if not code or price is None:
        return None
    return PriceRow(
        item_code=code.lstrip("0") or code,
        price=price,
        item_name=values.get("item_name"),
        manufacturer=values.get("manufacturer"),
        quantity=_decimal(values.get("quantity")),
        unit_qty=values.get("unit_qty"),
        unit_of_measure=values.get("unit_of_measure"),
        is_weighted=_bool(values.get("is_weighted")),
        unit_price=_decimal(values.get("unit_price")),
        price_updated_at=_datetime(values.get("price_updated_at")),
    )


def _sub_chain(text: str | None) -> str | None:
    """Chains without sub-chains fill in a number ("1", "000"): no sub-chain."""
    return None if not text or text.strip().isdigit() else text.strip()


def parse_stores_file(path: str | Path) -> tuple[str | None, str | None, list[StoreRow]]:
    """Parse a Stores file. Returns (chain_id, chain_name, stores)."""
    chain_id = None
    chain_name = None
    sub_chain = None
    stores: list[StoreRow] = []
    for _, el in _iterparse(Path(path)):
        name = _local(el.tag)
        if len(el) == 0:
            if name == "chainid" and chain_id is None:
                chain_id = _text(el)
            elif name == "chainname" and chain_name is None:
                chain_name = _text(el)
            elif name == "subchainname":
                sub_chain = _text(el)
            continue
        kids = _children(el)
        if "storeid" in kids and ("storename" in kids or "city" in kids):
            values = {STORE_ALIASES[k]: v for k, v in kids.items() if k in STORE_ALIASES}
            store_id = _int(values.get("store_id"))
            if store_id is None:
                continue
            stores.append(
                StoreRow(
                    chain_id=values.get("chain_id") or chain_id,
                    store_id=store_id,
                    name=values.get("name"),
                    sub_chain=_sub_chain(values.get("sub_chain") or sub_chain),
                    address=values.get("address"),
                    city=values.get("city"),
                    zip_code=values.get("zip_code"),
                )
            )
            if values.get("chain_name") and chain_name is None:
                chain_name = values["chain_name"]
            el.clear()
    if chain_id is None:
        chain_id = next((s.chain_id for s in stores if s.chain_id), None)
    return chain_id, chain_name, stores


def file_kind(name: str) -> str | None:
    lower = name.lower()
    if lower.startswith("pricefull"):
        return "pricefull"
    if lower.startswith("promofull"):
        return "promofull"
    if lower.startswith("store"):
        return "stores"
    return None


def file_timestamp(name: str) -> str:
    """Best-effort sortable timestamp from a file name (YYYYMMDDHHMM...)."""
    match = re.search(r"(?<!\d)(20\d{6})-?(\d{4,6})?(?!\d)", name)
    if not match:
        return ""
    return match.group(1) + (match.group(2) or "").ljust(6, "0")


def iter_files(folder: str | Path) -> Iterator[Path]:
    for path in sorted(Path(folder).rglob("*")):
        if path.is_file() and path.suffix.lower() in {".xml", ""}:
            yield path


# --------------------------------------------------------------------------- promotions


@dataclass
class PromoRow:
    promotion_id: str
    description: str | None
    starts_at: datetime | None
    ends_at: datetime | None
    club: str | None
    is_club_only: bool
    is_coupon: bool
    reward_type: str | None
    min_qty: Decimal | None
    max_qty: Decimal | None
    discounted_price: Decimal | None
    discounted_unit_price: Decimal | None
    discount_rate: Decimal | None
    min_purchase_amount: Decimal | None
    item_codes: list[str] = field(default_factory=list)


@dataclass
class PromoFile:
    chain_id: str | None
    store_id: int | None
    promotions: list[PromoRow] = field(default_factory=list)


def _start_end(values: dict, prefix: str) -> datetime | None:
    full = _datetime(values.get(f"promotion{prefix}datetime"))
    if full:
        return full
    day = values.get(f"promotion{prefix}date")
    hour = values.get(f"promotion{prefix}hour")
    if day and hour:
        return _datetime(f"{day} {hour}") or _datetime(day)
    return _datetime(day)


def _first(items: list[dict], promo: dict, key: str) -> str | None:
    for item in items:
        if item.get(key):
            return item[key]
    return promo.get(key)


def parse_promo_file(path: str | Path) -> PromoFile:
    """Parse a PromoFull/Promo file.

    Item-level fields (price, quantity, reward type) are taken from the first
    item that has them, falling back to the promotion's own fields, which is
    where older formats keep them.
    """
    chain_id = None
    store_id = None
    promos: list[PromoRow] = []
    for _, el in _iterparse(Path(path)):
        name = _local(el.tag)
        if len(el) == 0:
            if name == "chainid" and chain_id is None:
                chain_id = _text(el)
            elif name == "storeid" and store_id is None:
                store_id = _int(_text(el))
            continue
        kids = _children(el)
        if "promotionid" not in kids:
            continue
        items = [
            _children(sub)
            for sub in el.iter()
            if sub is not el and len(sub) and any(_local(c.tag) == "itemcode" for c in sub)
        ]
        codes = []
        for item in items:
            code = item.get("itemcode")
            if code:
                code = code.lstrip("0") or code
                if code not in codes:
                    codes.append(code)
        group_amount = next(
            (_text(g) for g in el.iter() if _local(g.tag) == "minpurchaseamount" and _text(g)), None
        )
        club = kids.get("clubid") or kids.get("clubs")
        promos.append(
            PromoRow(
                promotion_id=kids["promotionid"] or "",
                description=kids.get("promotiondescription"),
                starts_at=_start_end(kids, "start"),
                ends_at=_start_end(kids, "end"),
                club=club,
                is_club_only=bool(club) and not club.strip().startswith("0"),
                is_coupon=_bool(kids.get("additionaliscoupon")) or False,
                reward_type=_first(items, kids, "rewardtype"),
                min_qty=_decimal(_first(items, kids, "minqty")),
                max_qty=_decimal(_first(items, kids, "maxqty")),
                discounted_price=_decimal(_first(items, kids, "discountedprice")),
                discounted_unit_price=_decimal(_first(items, kids, "discountedpricepermida")),
                discount_rate=_decimal(_first(items, kids, "discountrate")),
                min_purchase_amount=_decimal(kids.get("minpurchaseamount") or group_amount),
                item_codes=codes,
            )
        )
        el.clear()
    return PromoFile(chain_id=chain_id, store_id=store_id, promotions=promos)
