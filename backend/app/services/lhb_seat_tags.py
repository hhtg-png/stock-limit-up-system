"""Well-known A-share Dragon-Tiger seat nicknames and chip-structure classification."""
from __future__ import annotations

from typing import Any, Dict, List, Optional, Tuple

# (substrings_all_required, tag_label, category)
_SEAT_RULES: Tuple[Tuple[Tuple[str, ...], str, str], ...] = (
    # Institutions & Northbound
    (("机构专用",), "机构专用", "org"),
    (("沪股通专用",), "沪股通", "northbound"),
    (("深股通专用",), "深股通", "northbound"),
    # Retail / Lhasa cluster ("拉萨天团")
    (("东方财富", "拉萨"), "拉萨天团", "retail"),
    (("东方财富", "昌都"), "拉萨天团", "retail"),
    (("东方财富", "山南"), "拉萨天团", "retail"),
    (("东方财富", "林芝"), "拉萨天团", "retail"),
    (("东方财富", "日喀则"), "拉萨天团", "retail"),
    # Quant-heavy seats
    (("中国国际金融", "上海分公司"), "量化常用", "quant"),
    (("华鑫证券", "上海分公司"), "量化常用", "quant"),
    (("华鑫证券", "上海宛平南路"), "量化常用", "quant"),
    (("华鑫证券", "上海莲花路"), "量化常用", "quant"),
    (("瑞银证券", "花园石桥路"), "外资/量化", "quant"),
    (("高盛", "上海"), "外资/量化", "quant"),
    (("摩根大通",), "外资/量化", "quant"),
    # Famous Youzi (hot money) seats
    (("银河证券", "大连黄河路"), "陈小群", "youzi"),
    (("中信建投", "北京东城分公司"), "呼家楼", "youzi"),
    (("中信证券", "北京呼家楼"), "呼家楼", "youzi"),
    (("广发证券", "北京建外大街"), "呼家楼", "youzi"),
    (("宜昌珍珠路",), "消闲派", "youzi"),
    (("宜昌沿江大道",), "消闲派", "youzi"),
    (("南京太平南路",), "作手新一", "youzi"),
    (("兴业证券", "陕西分公司"), "方新侠", "youzi"),
    (("中信证券", "西安朱雀大街"), "方新侠", "youzi"),
    (("上海长宁区江苏路",), "章盟主", "youzi"),
    (("上海江苏路",), "章盟主", "youzi"),
    (("宁波桑田路",), "桑田路", "youzi"),
    (("宁波彩虹北路",), "宁波系", "youzi"),
    (("宁波广福街",), "宁波系", "youzi"),
    (("天津东丽开发区二纬路",), "炒股养家", "youzi"),
    (("上海武定路",), "炒股养家", "youzi"),
    (("中信证券", "上海溧阳路"), "孙哥", "youzi"),
    (("成都北一环",), "成都系", "youzi"),
    (("成都蜀金路",), "成都系", "youzi"),
    (("北京中关村大街",), "中关村", "youzi"),
    (("咸宁咸宁大道",), "咸宁大道", "youzi"),
    (("杭州上塘路",), "上塘路", "youzi"),
    (("杭州延安路",), "杭州帮", "youzi"),
    (("杭州玉皇山南基金小镇",), "杭州帮", "youzi"),
    (("上海松江中山东路",), "中山东路", "youzi"),
    (("国信证券", "浙江互联网分公司"), "浙江活跃", "youzi"),
    (("华泰证券", "浙江分公司"), "浙江活跃", "youzi"),
    (("上海凯滨路",), "凯滨路", "youzi"),
    (("上海新闸路",), "新闸路", "youzi"),
    (("佛山季华六路",), "佛山系", "youzi"),
    (("佛山绿景路",), "佛山系", "youzi"),
    (("深圳益田路荣超商务中心",), "荣超系", "youzi"),
    (("深圳香蜜湖",), "深圳活跃", "youzi"),
    (("上海分公司", "国泰"), "上海活跃", "youzi"),
)


def tag_department_seat(name: str) -> Dict[str, str]:
    """Identify famous Youzi / Institution / Lhasa / Quant seat tag from official brokerage name."""
    raw = str(name or "").strip()
    if not raw:
        return {"seat_tag": "", "seat_category": ""}
    for tokens, label, category in _SEAT_RULES:
        if all(tok in raw for tok in tokens):
            return {"seat_tag": label, "seat_category": category}
    return {"seat_tag": "", "seat_category": ""}


def classify_chip_structure(
    buy_departments: List[Dict[str, Any]],
    sell_departments: List[Dict[str, Any]],
    *,
    org_net_value: Optional[float] = None,
    org_buy_num: Optional[int] = None,
    hot_money_net_value: Optional[float] = None,
) -> List[Dict[str, str]]:
    """Derive concise chip-structure signals from Buy-5 / Sell-5 seats and org/youzi net values."""
    tags: List[Dict[str, str]] = []

    buy_cats = [str(d.get("seat_category") or tag_department_seat(d.get("name", ""))["seat_category"]) for d in buy_departments]
    sell_cats = [str(d.get("seat_category") or tag_department_seat(d.get("name", ""))["seat_category"]) for d in sell_departments]

    lasa_buy = sum(1 for c in buy_cats if c == "retail")
    youzi_buy = sum(1 for c in buy_cats if c == "youzi")
    quant_total = sum(1 for c in buy_cats + sell_cats if c == "quant")
    north_buy = sum(1 for c in buy_cats if c == "northbound")

    org_net = float(org_net_value or 0)
    org_buys = int(org_buy_num or 0)
    hm_net = float(hot_money_net_value or 0)

    if org_net > 0 and (hm_net > 0 or youzi_buy >= 1):
        tags.append({
            "label": "机构+游资共振",
            "type": "danger",
            "reason": "机构净买入且知名游资席位同步介入",
        })
    elif org_net > 0 and org_buys >= 2:
        tags.append({
            "label": f"{org_buys}家机构扫货",
            "type": "danger",
            "reason": f"买方出现 {org_buys} 家机构专用席位且机构整体净买",
        })

    if lasa_buy >= 2:
        if org_net < -20_000_000:
            tags.append({
                "label": "机构出货/拉萨接盘",
                "type": "success",
                "reason": f"买五含 {lasa_buy} 家东财拉萨/西藏系席位，同时机构大幅净卖出",
            })
        else:
            tags.append({
                "label": f"拉萨接盘({lasa_buy}席)",
                "type": "warning",
                "reason": f"买五中出现 {lasa_buy} 家东方财富拉萨/西藏系席位，注意次日筹码承压",
            })

    if quant_total >= 2:
        tags.append({
            "label": "量化博弈",
            "type": "info",
            "reason": f"买卖前五含 {quant_total} 家量化高频常用席位",
        })

    if north_buy >= 1 and org_net >= 0:
        tags.append({
            "label": "陆股通参与",
            "type": "primary",
            "reason": "买五含沪/深股通专用席位",
        })

    return tags
