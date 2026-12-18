#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TVBox 源抓取清理引擎
- 抓取候选配置源（单仓 / 多仓）
- 解析 sites，按 api 去重
- 剔除打不开的配置源
- 输出合并后的干净单仓配置 + 清理报告

用法:
  python3 fetch_clean.py                # 抓全部、去重、写 output/
  python3 fetch_clean.py --probe        # 追加 site 级连通性探测（较慢）
"""
import os, sys, json, re, subprocess, hashlib
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import urlparse

BASE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(BASE, "data")
OUT  = os.path.join(BASE, "output")
os.makedirs(DATA, exist_ok=True); os.makedirs(OUT, exist_ok=True)

CURL = "curl"
CURL_ARGS = ["-fsSL", "--ssl-no-revoke", "--connect-timeout", "8", "--max-time", "25",
             "-A", "Mozilla/5.0 (Linux; Android 11)"]

# 候选源：优先放进国内可直连 / 实测可达的； GitHub 系作补充
SOURCES = [
    {"name": "肥猫",        "url": "http://肥猫.net/tv",                                          "group": "国内"},
    {"name": "小盒子4K",    "url": "http://xhztv.top/4k.json",                                    "group": "国内"},
    {"name": "小盒子单仓",  "url": "http://xhztv.top/xhz",                                        "group": "国内"},
    {"name": "老刘备OK",    "url": "https://raw.liucn.cc/box/m.json",                             "group": "国内"},
    {"name": "小马",        "url": "https://szyyds.cn/tv/x.json",                                 "group": "国内"},
    {"name": "巧记",        "url": "http://cdn.qiaoji8.com/tvbox.json",                           "group": "国内"},
    {"name": "摸鱼儿",      "url": "http://我不是.摸鱼儿.top",                                    "group": "国内"},
    {"name": "王二小",      "url": "https://9280.kstore.vip/newwex.json",                         "group": "国内"},
    {"name": "嗷呜",        "url": "https://9763.kstore.space/one.json",                          "group": "国内"},
    {"name": "欧歌",        "url": "https://xn--jory77o.v.nxog.top/m",                            "group": "国内"},
    {"name": "拾光多仓",    "url": "http://xmbjm.fh4u.org/dc.txt",                                "group": "国内"},
    {"name": "挺好分享多仓","url": "http://ztha.top/TVBox/GYCK.json",                             "group": "国内"},
    {"name": "饭太硬",      "url": "http://www.饭太硬.com/tv",                                    "group": "国内"},
    {"name": "饭太硬备1",   "url": "http://www.饭太硬.art/tv",                                    "group": "国内"},
    {"name": "TVboxorg聚合","url": "https://cdn.jsdelivr.net/gh/TVboxorg/TVbox@main/dist/official.json", "group": "GitHub"},
    {"name": "牛虎单仓",    "url": "https://raw.githubusercontent.com/niubihu1/tvbox/main/1.json", "group": "GitHub"},
    {"name": "Inliang自建", "url": "https://raw.githubusercontent.com/Inliang/tvbox/main/zijian.json","group": "GitHub"},
    {"name": "jovian多仓",  "url": "https://raw.githubusercontent.com/jovian-zhibai/tvbox-sync-config/main/output/%E5%A4%9A%E4%BB%93%E8%AE%A2%E9%98%85.json", "group": "GitHub"},
]


def fetch(url, timeout=25):
    args = [CURL, "-fsSL", "--ssl-no-revoke", "--connect-timeout", "8",
            "--max-time", str(timeout), url]
    try:
        p = subprocess.run(args, capture_output=True)
        if p.returncode != 0:
            return None, "curl_exit_%d" % p.returncode
        raw = p.stdout
        if not raw:
            return None, "empty"
        return raw, None
    except Exception as e:
        return None, str(e)[:80]


def parse_json_loose(raw):
    """兼容 BOM、前导 // 注释、多行注释、尾部逗号"""
    if raw is None:
        return None
    txt = raw.decode("utf-8-sig", errors="ignore").strip()
    # 去掉以 // 开头的整行注释（可能在首行或多行）
    txt = "\n".join(line for line in txt.splitlines()
                    if not line.strip().startswith("//"))
    txt = re.sub(r"/\*.*?\*/", "", txt, flags=re.S)     # 块注释
    txt = txt.lstrip("\ufeff \t\r\n")
    try:
        return json.loads(txt)
    except Exception:
        # 从"第一个 {/[ 之后紧跟合法结构"的位置尝试，逐字符找可解析起点
        for opener, closer in [("{", "}"), ("[", "]")]:
            start = 0
            while True:
                i = txt.find(opener, start)
                if i < 0:
                    break
                j = txt.rfind(closer)
                if j > i:
                    try:
                        return json.loads(txt[i:j+1])
                    except Exception:
                        pass
                start = i + 1
    return None


def norm_api(api):
    """接口归一化用于去重：去协议、去尾斜杠、小写"""
    if not isinstance(api, str):
        return ""
    s = api.strip().lower()
    s = re.sub(r"^https?://", "", s)
    s = s.rstrip("/")
    return s


def extract_sites(obj):
    """从单仓/多仓对象中抽出 sites 列表"""
    sites = []
    if isinstance(obj, dict):
        if isinstance(obj.get("sites"), list):
            sites += obj["sites"]
        # 有的多仓用 urls
        if isinstance(obj.get("urls"), list):
            for u in obj["urls"]:
                sites.append({"name": u.get("name", "repo"), "type": 0,
                              "api": u.get("url", ""), "_repo": True})
    elif isinstance(obj, list):
        for item in obj:
            if isinstance(item, dict):
                if isinstance(item.get("sites"), list):
                    sites += item["sites"]
                elif "url" in item:
                    sites.append({"name": item.get("name", "repo"), "type": 0,
                                  "api": item.get("url", ""), "_repo": True})
    return sites


def main():
    probe = "--probe" in sys.argv
    results = []
    invalid_sources = []
    all_sites = []       # (source, site)
    meta_best = {}       # spider / wallpaper 候选

    def work(src):
        raw, err = fetch(src["url"])
        return src, raw, err

    with ThreadPoolExecutor(max_workers=8) as ex:
        futs = [ex.submit(work, s) for s in SOURCES]
        for fut in as_completed(futs):
            src, raw, err = fut.result()
            if err:
                invalid_sources.append({"name": src["name"], "url": src["url"], "reason": err})
                results.append({"name": src["name"], "group": src["group"], "status": "INVALID",
                                "reason": err, "sites": 0})
                continue
            # 备份原始
            h = hashlib.md5(src["url"].encode()).hexdigest()[:8]
            fn = re.sub(r"[^\w\u4e00-\u9fff]", "_", src["name"]) + "_" + h + ".json"
            with open(os.path.join(DATA, fn), "wb") as f:
                f.write(raw)
            obj = parse_json_loose(raw)
            sites = extract_sites(obj)
            if isinstance(obj, dict):
                if obj.get("spider"): meta_best.setdefault("spider", obj["spider"])
                if obj.get("wallpaper"): meta_best.setdefault("wallpaper", obj["wallpaper"])
            results.append({"name": src["name"], "group": src["group"], "status": "OK",
                            "reason": "", "sites": len(sites), "file": fn,
                            "is_repo": any(s.get("_repo") for s in sites)})
            for s in sites:
                all_sites.append((src["name"], s))

    # 展开多仓条目：把指向子仓配置的 api 再抓一层
    expanded = []
    for srcname, s in all_sites:
        if s.get("_repo"):
            raw, err = fetch(s.get("api", ""), timeout=20)
            obj = parse_json_loose(raw) if not err else None
            sub = extract_sites(obj)
            if sub:
                for ss in sub:
                    expanded.append((srcname + "/" + s.get("name", "repo"), ss))
            else:
                expanded.append((srcname, s))
        else:
            expanded.append((srcname, s))

    # 去重：按归一化 api；保留首个，记录被去掉的重复
    seen = {}
    merged = []
    dup_removed = []
    for srcname, s in expanded:
        api = s.get("api", "")
        key = norm_api(api)
        if not key:
            continue
        if key in seen:
            dup_removed.append({"name": s.get("name"), "api": api, "from": srcname,
                                "dup_of": seen[key]})
            continue
        seen[key] = srcname
        clean = {k: v for k, v in s.items() if not k.startswith("_")}
        clean.setdefault("name", s.get("name") or "unnamed")
        clean.setdefault("type", 1)
        clean.setdefault("api", api)
        clean["_from"] = srcname
        merged.append(clean)

    # 可选：site 级连通性探测
    bad_sites = []
    if probe:
        def chk(site):
            api = site.get("api", "")
            p = urlparse(api)
            if p.scheme not in ("http", "https"):
                return site, True   # 非 http（如本地/clan）不判死
            raw, err = fetch(api, timeout=8)
            return site, err is None
        with ThreadPoolExecutor(max_workers=24) as ex:
            futs = {ex.submit(chk, s): s for s in merged}
            for fut in as_completed(futs):
                s, ok = fut.result()
                if not ok:
                    bad_sites.append({"name": s.get("name"), "api": s.get("api"), "from": s.get("_from")})
        if bad_sites:
            badkeys = {norm_api(b["api"]) for b in bad_sites}
            merged = [s for s in merged if norm_api(s.get("api")) not in badkeys]

    # 输出配置（_from 保留作来源标注，TVBox 忽略未知字段）
    config = {
        "spider": meta_best.get("spider", ""),
        "wallpaper": meta_best.get("wallpaper", ""),
        "sites": merged,
    }
    with open(os.path.join(OUT, "config.json"), "w", encoding="utf-8") as f:
        json.dump(config, f, ensure_ascii=False, indent=2)

    report = {
        "generated_at": __import__("datetime").datetime.now().astimezone().isoformat(),
        "probe_enabled": probe,
        "source_count": len(SOURCES),
        "source_ok": [r for r in results if r["status"] == "OK"],
        "source_invalid": invalid_sources,
        "raw_site_count": len(all_sites),
        "expanded_site_count": len(expanded),
        "merged_site_count": len(merged),
        "duplicate_removed_count": len(dup_removed),
        "bad_site_removed_count": len(bad_sites),
        "duplicate_removed": dup_removed,
        "bad_sites": bad_sites,
        "from_distribution": {},
    }
    for s in merged:
        frm = s.get("_from", "?")
        report["from_distribution"][frm] = report["from_distribution"].get(frm, 0) + 1
    with open(os.path.join(OUT, "report.json"), "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)

    print("=== 源状态 ===")
    for r in results:
        print("  [%s] %-16s sites=%-4s %s" % (r["status"], r["name"], r["sites"], r["reason"]))
    print("=== 清理结果 ===")
    print("  原始站点: %d  展开后: %d  去重后: %d" %
          (len(all_sites), len(expanded), len(merged)))
    print("  去重剔除: %d  失效剔除: %d" % (len(dup_removed), len(bad_sites)))
    print("  配置输出: %s" % os.path.join(OUT, "config.json"))
    print("  报告输出: %s" % os.path.join(OUT, "report.json"))


if __name__ == "__main__":
    main()
