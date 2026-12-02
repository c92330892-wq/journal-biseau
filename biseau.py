# =====================================================================
#  SCAN AUTOMATIQUE BISEAU (GitHub Actions + ntfy) · reprend à l'identique le BACKTEST « TA MÉTHODE » v2 : CANAL / BISEAU BAISSIER + PALIERS SUR LES FVG + STOP HORIZONTAL
#  Règles figées le 01/12/2026 avant la validation : ne pas modifier après avoir vu les résultats.
#  Univers : Top 50 CoinGecko actuel (Binance USDT > MEXC USDT > OKX USDC) · figures en 4H et en Daily
#
#  DEUX MODES (paramètre MODE) :
#   - "visuel"     : 2 dernières années, UNIQUEMENT les graphiques de tes cryptos (aucun chiffre) pour vérifier les FVG visés
#   - "validation" : du 01/12/2022 au 30/11/2024, période jamais regardée : LE test, à lancer une seule fois
#
#  SETUP : un canal ou biseau (mèches) casse par le haut ; il reste au moins un FVG baissier ouvert (4H ou Daily)
#          au-dessus de l'entrée ; la bougie de cassure n'a pas déjà atteint le 1er FVG.
#  ENTRÉE : ouverture de la bougie qui suit la clôture de cassure.
#  STOP : ligne horizontale au niveau de la droite basse au moment de la cassure ; sortie sur une clôture
#         en dessous (4H pour une figure 4H, Daily pour une figure Daily).
#  PALIERS : tous les FVG baissiers ouverts au-dessus (4H et Daily), fusionnés s'ils se chevauchent,
#            taille mini 0,5 ATR, 5 plus proches au maximum.
#  RÈGLE PRINCIPALE (désignée à l'avance) : figures DAILY · part égale vendue au milieu de chaque palier ·
#            stop inchangé · BTC haussier. Le reste (figures 4H, autres sorties) est exploratoire.
# =====================================================================
import subprocess, sys
try:
    import ccxt
except ImportError:
    subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "ccxt"])
    import ccxt
import os, time, io, base64, math, pickle, socket
from datetime import datetime, timezone, timedelta
import requests
import urllib3.util.connection as _uc
_uc.allowed_gai_family = lambda: socket.AF_INET           # force l'IPv4 (Colab)
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

# ---------------------------------------------------------------------
# PARAMÈTRES
# ---------------------------------------------------------------------
MODE             = "validation"     # "visuel" d'abord, puis "validation" (une seule fois)
CRYPTOS_A_VOIR   = ["ICP", "AVAX", "UNI", "ARB", "SOL"]
MAX_PAR_CRYPTO   = 12
VALIDATION       = ("2022-12-01", "2024-11-30")

TOP_N            = 50
TIMEFRAME        = "4h"     # bougies téléchargées ; le Daily est reconstruit à partir du 4H
JOURS_HISTO      = 730 if MODE == "visuel" else (datetime.now(timezone.utc) - pd.Timestamp(VALIDATION[0], tz="UTC")).days + 1
BOUGIES_CHAUFFE  = 1500     # ≈ 250 jours avant la période (grandes figures Daily, FVG anciens)
TF_MS            = 4 * 3600_000
DOSSIER          = "/content" if os.path.isdir("/content") else "."
CACHE            = os.path.join(DOSSIER, f"cache_bougies_4h_{MODE}_{JOURS_HISTO}j_top{TOP_N}_c{BOUGIES_CHAUFFE}.pkl")
CACHE_HEURES     = 24

# --- Détection (calibrée avec toi ; les canaux courts et pentus sont gardés : le FVG ouvert fait le tri) ---
ECHELLES = {
    "4h": [dict(K=2,  MIN=10,  MAX=42,  BAISSE=0.06, CONTACTS=(2, 4), nom="très petite"),
           dict(K=3,  MIN=24,  MAX=120, BAISSE=0.05, CONTACTS=(2, 4), nom="petite"),
           dict(K=6,  MIN=45,  MAX=250, BAISSE=0.08, CONTACTS=(2, 5), nom="moyenne"),
           dict(K=12, MIN=90,  MAX=450, BAISSE=0.12, CONTACTS=(3, 6), nom="grande")],
    "1d": [dict(K=2,  MIN=6,   MAX=20,  BAISSE=0.10, CONTACTS=(2, 4), nom="très petite"),
           dict(K=3,  MIN=15,  MAX=60,  BAISSE=0.08, CONTACTS=(2, 4), nom="petite"),
           dict(K=5,  MIN=30,  MAX=150, BAISSE=0.12, CONTACTS=(2, 5), nom="moyenne")],
}
TOL_CONTACT_ATR  = 0.35
TOL_MECHE_ATR    = 0.35
MECHES_TOLEREES  = 1
CLOTURES_HORS    = 0.04
RATIO_PENTES     = (0.3, 1.2)
CASSURE_ATR      = 0.25
CASSE_BAS_ATR    = 1.0
DEPARTS_TESTES   = 10
PIC_MECHE_ATR    = 1.2
TF_FIGURES       = ("4h", "1d")
PENTE_DISTINCTE  = 2.0      # une petite figure 2x plus pentue que la grande qui la contient est gardée

# --- FVG ---
FVG_RECUL_4H     = 300      # FVG 4H formés dans les 50 jours avant la cassure
FVG_RECUL_1D     = 250      # FVG Daily formés dans les 250 jours avant la cassure
FVG_MARGE        = 0.002    # le FVG doit être entièrement au-dessus de l'entrée (+0,2 %)
FVG_MIN_ATR      = 0.5      # FVG plus petit que 0,5 ATR (de son unité de temps) : ignoré
MAX_PALIERS      = 5

# --- Trades ---
DUREE_MAX_4H     = 360      # figure 4H : 60 jours max
DUREE_MAX_1D     = 720      # figure Daily : 120 jours max (en bougies 4H)
FRAIS_PAR_COTE   = 0.001
BTC_SMA_JOURS    = 50
NB_GRAPHIQUES    = 24

EXCLUS = {  # stablecoins, wrapped, staked, or tokenisé...
    "usdt","usdc","dai","fdusd","tusd","usde","usds","pyusd","usd1","busd","rlusd","usdd","usdp",
    "gusd","frax","lusd","usdx","usdb","usd0","susde","susds","bsc-usd","usdtb","usdf","usdg","eurc",
    "wbtc","weth","steth","wsteth","weeth","cbbtc","wbeth","reth","jitosol","msol","ezeth","lbtc",
    "solvbtc","rseth","meth","bnsol","cbeth","oseth","sweth","tbtc","clbtc","xaut","paxg","wbnb",
    "bbsol","jupsol","lseth","stkaave","bfusd","buidl","ousg","syrupusdc","wtrx","weeths","wsol",
}

# ---------------------------------------------------------------------
# 1. UNIVERS : TOP COINGECKO
# ---------------------------------------------------------------------
def requete(url, params=None, essais=4):
    """Requête HTTP avec nouvelles tentatives (coupures réseau ponctuelles de Colab)."""
    for k in range(essais):
        try:
            r = requests.get(url, params=params, timeout=30)
            r.raise_for_status()
            return r
        except Exception as e:
            if k == essais - 1:
                raise
            print(f"  ... connexion échouée ({type(e).__name__}), nouvel essai dans {5 * (k + 1)} s")
            time.sleep(5 * (k + 1))

def top_coingecko(n):
    url = "https://api.coingecko.com/api/v3/coins/markets"
    out = []
    for page in (1, 2, 3, 4):
        try:
            out += requete(url, {"vs_currency": "usd", "order": "market_cap_desc",
                                 "per_page": 250, "page": page}).json()
        except Exception as e:
            if not out:
                raise
            print(f"  ! page {page} CoinGecko indisponible, on continue avec {len(out)} cryptos :", type(e).__name__)
            break
        if len(out) >= max(2 * n if n <= 125 else 1.4 * n, 250):                           # 250 cryptos suffisent largement pour un top 100
            break
        time.sleep(2)
    coins = []
    for c in out:
        sym = c["symbol"].lower()
        name = c["name"].lower()
        if (sym in EXCLUS or "usd" in sym or "wrapped" in name or "staked" in name or "bridged" in name
                or "tokenized" in name or "xstock" in name):
            continue
        coins.append({"symbol": sym.upper(), "name": c["name"], "rank": c["market_cap_rank"]})
    return coins

# ---------------------------------------------------------------------
# 2. EXCHANGES
#    Binance : appelé en direct via data-api.binance.vision
#              (évite le blocage géographique des serveurs Colab)
#    MEXC / OKX : via ccxt
# ---------------------------------------------------------------------
BINANCE = "https://data-api.binance.vision/api/v3"

def binance_paires():
    try:
        r = requete(f"{BINANCE}/exchangeInfo", {"permissions": "SPOT"})
        return {s["baseAsset"]: s["symbol"] for s in r.json()["symbols"]
                if s["quoteAsset"] == "USDT" and s["status"] == "TRADING"}
    except Exception as e:
        print("  ! Binance indisponible :", e)
        return {}

def binance_bougies(symbol, since_ms):
    rows, start = [], since_ms
    now = int(time.time() * 1000)
    while start < now:
        r = requete(f"{BINANCE}/klines", {"symbol": symbol, "interval": TIMEFRAME,
                                          "startTime": start, "limit": 1000})
        data = r.json()
        if not data:
            break
        rows += [[d[0], float(d[1]), float(d[2]), float(d[3]), float(d[4]), float(d[5])] for d in data]
        start = data[-1][0] + TF_MS
        if len(data) < 1000:
            break
        time.sleep(0.2)
    return rows

def ccxt_init(nom):
    try:
        ex = getattr(ccxt, nom)({"enableRateLimit": True})
        ex.load_markets()
        return ex
    except Exception as e:
        print(f"  ! {nom} indisponible :", e)
        return None

def ccxt_bougies(ex, symbol, since_ms):
    rows, start = [], since_ms
    now = int(time.time() * 1000)
    while start < now:
        data = ex.fetch_ohlcv(symbol, TIMEFRAME, since=start, limit=300)
        if not data:
            break
        rows += data
        nouveau = data[-1][0] + TF_MS
        if nouveau <= start:
            break
        start = nouveau
    return rows

def vers_df(rows):
    df = pd.DataFrame(rows, columns=["ts", "open", "high", "low", "close", "volume"])
    df = df.drop_duplicates("ts").sort_values("ts")
    df["date"] = pd.to_datetime(df["ts"], unit="ms", utc=True)
    now = int(time.time() * 1000)
    df = df[df["ts"] + TF_MS <= now]        # on enlève la bougie en cours (pas encore clôturée)
    return df.set_index("date")[["open", "high", "low", "close", "volume"]].astype(float)

def charger_donnees(coins):
    if os.path.exists(CACHE) and time.time() - os.path.getmtime(CACHE) < CACHE_HEURES * 3600:
        print("Cache récent trouvé, rechargement sans téléchargement.")
        with open(CACHE, "rb") as f:
            return pickle.load(f)
    since = int((datetime.now(timezone.utc) - timedelta(days=JOURS_HISTO)).timestamp() * 1000) \
            - BOUGIES_CHAUFFE * TF_MS
    print("Chargement des paires disponibles...")
    bn = binance_paires()
    mexc = ccxt_init("mexc")
    okx = ccxt_init("okx")
    donnees = {}
    for c in coins:
        if len(donnees) >= TOP_N:
            break
        s = c["symbol"]
        try:
            if s in bn:
                rows, src, paire = binance_bougies(bn[s], since), "Binance", f"{s}/USDT"
            elif mexc and f"{s}/USDT" in mexc.markets:
                rows, src, paire = ccxt_bougies(mexc, f"{s}/USDT", since), "MEXC", f"{s}/USDT"
            elif okx and f"{s}/USDC" in okx.markets:
                rows, src, paire = ccxt_bougies(okx, f"{s}/USDC", since), "OKX", f"{s}/USDC"
            else:
                print(f"  - {s} : introuvable sur les 3 exchanges")
                continue
            df = vers_df(rows)
            if len(df) < 300:
                print(f"  - {s} : historique trop court ({len(df)} bougies)")
                continue
            donnees[s] = {"df": df, "source": src, "paire": paire, "rank": c["rank"]}
            print(f"  {len(donnees):3d}. {paire:<14} {src:<8} {len(df)} bougies")
        except Exception as e:
            print(f"  ! {s} : erreur {e}")
    with open(CACHE, "wb") as f:
        pickle.dump(donnees, f)
    return donnees

# ---------------------------------------------------------------------
# 3. INDICATEURS
# ---------------------------------------------------------------------
def atr(df, n=14):
    pc = df["close"].shift(1)
    tr = pd.concat([df["high"] - df["low"], (df["high"] - pc).abs(), (df["low"] - pc).abs()], axis=1).max(axis=1)
    return tr.rolling(n, min_periods=n).mean().bfill().values

# ---------------------------------------------------------------------
# 4. DÉTECTION (calibration validée avec toi)
# ---------------------------------------------------------------------
def pivots(h, l, K):
    ph, pl = [], []
    for i in range(K, len(h) - K):
        if h[i] >= h[i - K:i + K + 1].max() and h[i] > h[i - K:i].max():
            ph.append(i)
        if l[i] <= l[i - K:i + K + 1].min() and l[i] < l[i - K:i].min():
            pl.append(i)
    return ph, pl

def meilleure_droite(points, val, a, depart, sens):
    """sens = +1 : résistance (les points doivent être dessous) ; -1 : support (dessus).
       depart = indice imposé du 1er point (sommet de départ) ou None (on essaie toutes les paires)."""
    best = None
    paires = [(depart, j) for j in points if j > depart] if depart is not None else \
             [(i, j) for ii, i in enumerate(points) for j in points[ii + 1:] if j - i >= 5]
    for i, j in paires:
        s = (val[j] - val[i]) / (j - i)
        ligne = lambda x: val[i] + s * (x - i)
        pts = points if depart is None else [depart] + [p for p in points if p > depart]
        ecart = np.array([(val[p] - ligne(p)) * sens / a[p] for p in pts])
        traverse = int((ecart > TOL_MECHE_ATR).sum())
        if traverse > MECHES_TOLEREES:
            continue
        contacts = int((np.abs(ecart) <= TOL_CONTACT_ATR).sum())
        score = (contacts - 2 * traverse, j - i)
        if best is None or score > best[0]:
            best = (score, i, s, contacts, traverse)
    return best

def construire(t, S, o, h, l, c, a, ph, pl, ech, tf):
    K = ech["K"]
    if not (ech["MIN"] <= t - S <= ech["MAX"]):
        return None
    H = [j for j in ph if S < j <= t - K]
    L = [j for j in pl if S < j <= t - K]
    if len(H) < 1 or len(L) < 2:
        return None
    r = meilleure_droite(H, h, a, S, +1)
    s_ = meilleure_droite(L, l, a, None, -1)
    if r is None or s_ is None:
        return None
    _, i_r, su, cr, _ = r
    _, i_s, sl, cs, _ = s_
    U = lambda x: h[i_r] + su * (x - i_r)
    Lw = lambda x: l[i_s] + sl * (x - i_s)
    if su >= 0 or not (RATIO_PENTES[0] <= sl / su <= RATIO_PENTES[1]):
        return None
    cmin, ctot = ech["CONTACTS"]
    if cr < cmin or cs < cmin or cr + cs < ctot:
        return None
    l0, lt = U(S) - Lw(S), U(t) - Lw(t)
    if l0 <= 0 or lt <= 0 or lt / l0 > 1.15:
        return None
    if (U(S) - U(t)) / U(S) < ech["BAISSE"]:
        return None
    # le prix doit encore toucher les DEUX droites dans le dernier tiers de la figure (sinon les droites « flottent »)
    tiers = S + (t - S) * 2 / 3
    H3 = [j for j in [S] + H if j >= tiers]
    L3 = [j for j in L if j >= tiers]
    if not any(abs(h[j] - U(j)) <= TOL_CONTACT_ATR * a[j] for j in H3):
        return None
    if not any(abs(l[j] - Lw(j)) <= TOL_CONTACT_ATR * a[j] for j in L3):
        return None
    xs = np.arange(S, t + 1)
    hors = ((c[xs] > U(xs) + 0.3 * a[xs]) | (c[xs] < Lw(xs) - 0.3 * a[xs])).sum()
    if hors > max(2, CLOTURES_HORS * len(xs)):
        return None
    return dict(S=S, i_r=i_r, su=su, i_s=i_s, sl=sl, h_r=h[i_r], l_s=l[i_s], contacts_haut=cr, contacts_bas=cs,
                forme="canal parallèle" if sl / su > 0.75 else "biseau", K=K)

def Uf(w, x): return w["h_r"] + w["su"] * (x - w["i_r"])
def Lf(w, x): return w["l_s"] + w["sl"] * (x - w["i_s"])

def detecter_echelle(o, h, l, c, a, ech, tf):
    K = ech["K"]
    ph, pl = pivots(h, l, K)
    conf = set(i + K for i in ph) | set(i + K for i in pl)
    figures, w, min_start, sous = [], None, 0, 0
    for t in range(len(c)):
        if t in conf:
            if w is None:
                # départ libre : on teste les sommets marqués de la fenêtre (pas forcément le plus haut)
                cand = [j for j in ph if max(min_start, t - ech["MAX"]) <= j <= t - ech["MIN"]]
                cand = [j for j in cand if h[j] - max(o[j], c[j]) <= PIC_MECHE_ATR * a[j]]   # pas de départ sur une mèche de pic
                cand = sorted(cand, key=lambda j: -h[j])[:DEPARTS_TESTES]
                best = None
                for S in cand:
                    nw = construire(t, S, o, h, l, c, a, ph, pl, ech, tf)
                    if nw is not None:
                        sc = (nw["contacts_haut"] + nw["contacts_bas"], t - S)
                        if best is None or sc > best[0]:
                            best = (sc, nw)
                if best:
                    w = best[1]; w["t_maj"] = t; w["t_det"] = t
            else:
                nw = construire(t, w["S"], o, h, l, c, a, ph, pl, ech, tf)   # on affine la même figure
                if nw is not None:
                    nw["t_maj"] = t; nw["t_det"] = w["t_det"]; w = nw
        if w is None or t <= w["t_maj"]:
            continue
        if c[t] > Uf(w, t) + CASSURE_ATR * a[t]:
            figures.append(dict(w, fin=t, issue="cassure haussière")); w, min_start, sous = None, t, 0
            continue
        sous = sous + 1 if c[t] < Lf(w, t) - CASSE_BAS_ATR * a[t] else 0
        if sous >= 2:
            figures.append(dict(w, fin=t, issue="cassure baissière")); w, min_start, sous = None, t, 0
        elif t - w["S"] > ech["MAX"]:
            figures.append(dict(w, fin=t, issue="expirée")); w, min_start, sous = None, t, 0
    if w is not None:
        figures.append(dict(w, fin=len(c) - 1, issue="en cours"))
    return figures


# ---------------------------------------------------------------------
# 5. OUTILS
# ---------------------------------------------------------------------
def reech_1d(df):
    return df.resample("1D", label="left", closed="left").agg(
        {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}).dropna()

def filtre_btc(donnees):
    if "BTC" not in donnees:
        print("  ! BTC absent : filtre BTC impossible")
        return None
    cl = donnees["BTC"]["df"]["close"].resample("1D").last()
    sma = cl.rolling(BTC_SMA_JOURS, min_periods=BTC_SMA_JOURS).mean()
    ok = (cl > sma).astype(float)
    ok[sma.isna()] = np.nan
    return ok.shift(1)

def btc_ok(btc, ts):
    if btc is None:
        return True
    return bool(btc.get(ts.floor("D"), np.nan) == 1.0)

def perf(e, s):
    return (s * (1 - FRAIS_PAR_COTE)) / (e * (1 + FRAIS_PAR_COTE)) - 1

def fvg_ouverts(df, t_ts, recul, tf):
    """FVG baissiers formés dans les `recul` bougies avant t_ts et PAS ENTIÈREMENT comblés jusqu'à t_ts :
       on garde la partie encore ouverte (du plus haut atteint depuis, jusqu'au haut du FVG)."""
    idx = df.index
    t = int(np.searchsorted(idx.values, t_ts.to_datetime64(), side="right")) - 1
    h, l = df["high"].values, df["low"].values
    res = []
    for i in range(max(2, t - recul), t + 1):
        if h[i] < l[i - 2]:
            bas, haut = h[i], l[i - 2]
            mx = h[i + 1: t + 1].max() if i < t else -np.inf
            if mx < haut:                                # pas entièrement comblé : on garde la partie restante
                res.append(dict(bas=max(bas, mx), haut=haut, bas0=bas, ts=idx[i - 1], tf=tf))
    return res


def figures(df, tf):
    o, h, l, c = (df[k].values for k in ("open", "high", "low", "close"))
    a = atr(df)
    tout = []
    for ech in ECHELLES[tf]:
        for w in detecter_echelle(o, h, l, c, a, ech, tf):
            w["taille"], w["tf"] = ech["nom"], tf
            tout.append(w)
    sig = []
    for f in tout:
        if f["issue"] != "cassure haussière" or f["fin"] + 1 >= len(c):
            continue
        dedans = False
        for g in tout:
            if g["K"] > f["K"] and g["t_det"] < f["fin"] <= g["fin"] and g["S"] <= f["S"]:
                if abs(f["su"] / f["h_r"]) < PENTE_DISTINCTE * abs(g["su"] / g["h_r"]):
                    dedans = True; break
        if not dedans:
            sig.append(f)
    # même figure détectée à 2 échelles (cassures à moins de 3 bougies, figures qui se recouvrent) : on garde la plus grande
    sig.sort(key=lambda f: -f["K"])
    gard = []
    for f in sig:
        if not any(abs(f["fin"] - g["fin"]) <= 3 and min(f["fin"], g["fin"]) - max(f["S"], g["S"]) > 0.5 * (f["fin"] - f["S"])
                   for g in gard):
            gard.append(f)
    return sorted(gard, key=lambda f: f["fin"])


# ---------------------------------------------------------------------
# 6. PALIERS : tous les FVG ouverts au-dessus (4H et Daily)
# ---------------------------------------------------------------------
def paliers(d4, d1, a4, a1, ts_av4, ts_av1, e):
    """FVG ouverts juste AVANT la bougie de cassure, au-dessus de l'entrée, taille >= 0,5 ATR, fusionnés."""
    zones = []
    for z in fvg_ouverts(d4, ts_av4, FVG_RECUL_4H, "4H"):
        i = int(np.searchsorted(d4.index.values, z["ts"].to_datetime64()))
        if z["haut"] - z["bas0"] >= FVG_MIN_ATR * a4[min(i, len(a4) - 1)]:
            zones.append(z)
    for z in fvg_ouverts(d1, ts_av1, FVG_RECUL_1D, "Daily"):
        i = int(np.searchsorted(d1.index.values, z["ts"].to_datetime64()))
        if z["haut"] - z["bas0"] >= FVG_MIN_ATR * a1[min(i, len(a1) - 1)]:
            zones.append(z)
    zones = sorted([z for z in zones if z["bas"] > e * (1 + FVG_MARGE)], key=lambda z: z["bas"])
    fus = []
    for z in zones:                                      # fusion des zones qui se chevauchent
        if fus and z["bas"] <= fus[-1]["haut"]:
            fus[-1]["haut"] = max(fus[-1]["haut"], z["haut"])
            fus[-1]["tf"] = "4H+Daily" if fus[-1]["tf"] != z["tf"] else z["tf"]
            fus[-1]["ts"] = min(fus[-1]["ts"], z["ts"])
        else:
            fus.append(dict(z))
    return fus[:MAX_PALIERS]

# ---------------------------------------------------------------------
# 7. SIMULATION SUR BOUGIES 4H
# ---------------------------------------------------------------------
def simuler(D4, idx4, x0, e, stop, cibles, duree, stop_daily, stop_entree_apres_1=False):
    """cibles = liste (prix, part) croissante. Objectifs touchés en séance ; stop = clôture sous la ligne.
       Renvoie (x_sortie, pct, raison, nb_paliers_atteints)."""
    o, h, l, c = D4
    n = len(c)
    fin = min(n, x0 + duree)
    reste, gain, k = 1.0, 0.0, 0
    st = stop
    for x in range(x0, fin):
        if stop_entree_apres_1 and k >= 1 and x > x0 and l[x] <= e:             # stop remonté à l'entrée (en séance)
            return x, gain + reste * perf(e, min(e, o[x])), "stop à l'entrée", k
        while k < len(cibles) and h[x] >= cibles[k][0]:
            px = max(cibles[k][0], o[x]) if x > x0 else cibles[k][0]
            gain += cibles[k][1] * perf(e, px); reste -= cibles[k][1]; k += 1
        if reste <= 1e-9:
            return x, gain, "tous les paliers atteints", k
        cloture = (idx4[x].hour == 20) if stop_daily else True
        if cloture and c[x] < st:
            return x, gain + reste * perf(e, c[x]), "stop (clôture sous la ligne)", k
    x = fin - 1
    return x, gain + reste * perf(e, c[x]), ("en cours" if x0 + duree > n else "durée max"), k

SORTIES = ["Paliers égaux (milieu de chaque FVG)", "Paliers + stop à l'entrée après le 1er",
           "Tout au 1er palier", "Tout au dernier palier",
           "Paliers égaux (bas de chaque FVG)", "Paliers égaux (haut de chaque FVG)"]
PRINCIPALE = SORTIES[0]

# ---------------------------------------------------------------------
# 8. PARCOURS D'UNE CRYPTO
# ---------------------------------------------------------------------
def analyser(sym, info, debut_ts, fin_ts, btc):
    d4 = info["df"]
    d1 = reech_1d(d4)
    a4, a1 = atr(d4), atr(d1)
    idx4 = d4.index
    D4 = tuple(d4[k].values for k in ("open", "high", "low", "close"))
    trades, ignores = [], {"pas de FVG ouvert au-dessus": 0, "1er FVG déjà atteint par la bougie de cassure": 0}
    sigs = []
    for tf, dd in [z for z in (("4h", d4), ("1d", d1)) if z[0] in TF_FIGURES]:
        for f in figures(dd, tf):
            ts_cass = dd.index[f["fin"]]
            if not (debut_ts <= ts_cass <= fin_ts):
                continue
            sigs.append((dd.index[f["fin"] + 1], tf, f, dd))
    sigs.sort(key=lambda z: (z[0], z[1] != "1d"))
    occupe, vus = {}, set()
    for ts_entree, tf, f, dd in sigs:
        x0 = int(np.searchsorted(idx4.values, ts_entree.to_datetime64()))
        if x0 >= len(idx4) or (x0, tf) in vus:
            continue
        vus.add((x0, tf))
        e = D4[0][x0]
        stop = Lf(f, f["fin"])
        if stop >= e:
            continue
        ts_cass = dd.index[f["fin"]]
        if tf == "4h":
            ts_av4, ts_av1 = ts_cass - pd.Timedelta(hours=1), ts_cass.floor("D") - pd.Timedelta(days=1)
        else:
            ts_av4, ts_av1 = ts_cass - pd.Timedelta(hours=1), ts_cass - pd.Timedelta(days=1)
        zones = paliers(d4, d1, a4, a1, ts_av4, ts_av1, min(e, dd["close"].values[f["fin"]]))
        if not zones:
            ignores["pas de FVG ouvert au-dessus"] += 1
            continue
        if dd["high"].values[f["fin"]] >= zones[0]["bas"]:
            ignores["1er FVG déjà atteint par la bougie de cassure"] += 1
            continue
        zones = [z for z in zones if z["bas"] > e * (1 + FVG_MARGE)]
        if not zones:
            continue
        mil = [(z["bas"] + z["haut"]) / 2 for z in zones]
        n_ = len(mil)
        variantes = {SORTIES[0]: ([(m, 1 / n_) for m in mil], False),
                     SORTIES[1]: ([(m, 1 / n_) for m in mil], True),
                     SORTIES[2]: ([(mil[0], 1.0)], False),
                     SORTIES[3]: ([(mil[-1], 1.0)], False),
                     SORTIES[4]: ([(z["bas"] * 1.001, 1 / n_) for z in zones], False),
                     SORTIES[5]: ([(z["haut"], 1 / n_) for z in zones], False)}
        duree = DUREE_MAX_4H if tf == "4h" else DUREE_MAX_1D
        ok_btc = btc_ok(btc, ts_entree)
        risque = (e - stop) / e
        base = dict(symbole=sym, paire=info["paire"], source=info["source"], tf_figure="4H" if tf == "4h" else "Daily",
                    taille=f["taille"], forme=f["forme"], btc=ok_btc, date_entree=ts_entree, x0=x0, entree=e, stop=stop,
                    risque=risque, nb_paliers=n_, dist_1=zones[0]["bas"] / e - 1, dist_dernier=mil[-1] / e - 1,
                    _zones=zones, _f=f, _tf=tf)
        for nom, (cibles, be) in variantes.items():
            if ok_btc and occupe.get(nom, -1) >= x0:
                continue
            xs, pct, raison, k = simuler(D4, idx4, x0, e, stop, cibles, duree, tf == "1d", be)
            if ok_btc:
                occupe[nom] = xs
            trades.append(dict(base, sortie_type=nom, x_sortie=xs, date_sortie=idx4[xs], pct=pct,
                               R=pct / risque if risque > 0 else np.nan, raison=raison, paliers_atteints=k,
                               nb_heures=(xs - x0 + 1) * 4))
    return trades, ignores

def periode():
    maint = datetime.now(timezone.utc)
    if MODE == "visuel":
        return pd.Timestamp(maint - timedelta(days=730)), pd.Timestamp(maint)
    return pd.Timestamp(VALIDATION[0], tz="UTC"), pd.Timestamp(VALIDATION[1], tz="UTC") + pd.Timedelta(hours=23)

def lancer_analyse(donnees):
    btc = filtre_btc(donnees)
    debut, fin = periode()
    coupure = debut + (fin - debut) / 2
    T, IG = [], {}
    for k, (sym, info) in enumerate(donnees.items()):
        t_, ig = analyser(sym, info, debut, fin, btc)
        T += t_
        for k_, v in ig.items():
            IG[k_] = IG.get(k_, 0) + v
        if (k + 1) % 10 == 0:
            print(f"  {k + 1}/{len(donnees)} cryptos analysées")
    T = pd.DataFrame(T)
    if len(T):
        T["annee"] = np.where(T["date_entree"] < coupure, "Année 1", "Année 2")
    return T, IG, coupure, debut, fin, btc is not None

# ---------------------------------------------------------------------
# 8. STATISTIQUES (trades encore ouverts COMPRIS, au cours actuel)
# ---------------------------------------------------------------------
def png(fig):
    buf = io.BytesIO(); fig.tight_layout(); fig.savefig(buf, format="png"); plt.close(fig)
    return base64.b64encode(buf.getvalue()).decode()

def ic_bootstrap(x, n=2000, seed=1):
    x = np.asarray(x, float)
    if len(x) < 5:
        return np.nan, np.nan
    m = np.random.default_rng(seed).choice(x, (n, len(x))).mean(axis=1)
    return np.percentile(m, 5), np.percentile(m, 95)

def ligne(g):
    if len(g) == 0:
        return {"Trades": 0}
    lo, hi = ic_bootstrap(g["pct"])
    gains, pertes = g.loc[g["pct"] > 0, "pct"].sum(), -g.loc[g["pct"] < 0, "pct"].sum()
    a1, a2 = g[g["annee"] == "Année 1"], g[g["annee"] == "Année 2"]
    f = lambda s: f"{s['pct'].mean() * 100:+.2f} % ({len(s)})" if len(s) else "-"
    return {"Trades": len(g), "dont ouverts": int((g["raison"] == "en cours").sum()),
            "Réussite": f"{(g['pct'] > 0).mean():.0%}", "Gain moyen": f"{g['pct'].mean() * 100:+.2f} %",
            "Fourchette 90 %": f"{lo * 100:+.2f} / {hi * 100:+.2f} %" if not np.isnan(lo) else "-",
            "Profit factor": f"{gains / pertes:.2f}" if pertes > 0 else "∞",
            "Gain moyen (R)": f"{g['R'].mean():+.2f}", "Risque moyen": f"{g['risque'].mean() * 100:.1f} %",
            "Durée moy. (j)": f"{g['nb_heures'].mean() / 24:.1f}", "Année 1": f(a1), "Année 2": f(a2)}

def table(T, cles):
    L = [{**dict(zip(cles, k if isinstance(k, tuple) else (k,))), **ligne(g)} for k, g in T.groupby(cles, sort=False)]
    return pd.DataFrame(L).to_html(index=False, classes="t") if L else "<p>Aucun trade.</p>"

def verdict(g):
    if len(g) < 20:
        return "<span class='neutre'>trop peu de trades pour conclure</span>"
    lo, _ = ic_bootstrap(g["pct"])
    a1 = g.loc[g["annee"] == "Année 1", "pct"].mean(); a2 = g.loc[g["annee"] == "Année 2", "pct"].mean()
    if g["pct"].mean() > 0 and a1 > 0 and a2 > 0 and lo > 0:
        return "<span class='bon'>positif sur les 2 années, fourchette au-dessus de 0 : solide</span>"
    if g["pct"].mean() > 0 and a1 > 0 and a2 > 0:
        return "<span class='neutre'>positif les 2 années, mais la fourchette touche 0 (pas encore prouvé)</span>"
    if g["pct"].mean() > 0:
        return "<span class='neutre'>positif en moyenne mais pas les 2 années</span>"
    return "<span class='mauvais'>négatif</span>"

CSS = """<style>
body{font-family:Arial,Helvetica,sans-serif;margin:20px;color:#222;max-width:1150px;line-height:1.5}
h1{font-size:22px}h2{font-size:18px;margin-top:34px;border-bottom:1px solid #ddd;padding-bottom:4px}h3{font-size:15px}
table.t{border-collapse:collapse;font-size:13px;margin:8px 0}
table.t th,table.t td{border:1px solid #ddd;padding:4px 8px;text-align:right}
table.t th{background:#f3f2ee}.note{color:#666;font-size:13px}
img{max-width:100%;border:1px solid #eee;margin:6px 0}
.resume{background:#eef5ec;border:1px solid #c0dd97;padding:12px 18px;border-radius:8px;font-size:15px}.resume li{margin:7px 0}
.box{background:#f7f6f2;padding:10px 14px;border-radius:8px;font-size:13px}
.bon{color:#3B6D11;font-weight:bold}.mauvais{color:#A32D2D;font-weight:bold}.neutre{color:#854F0B;font-weight:bold}
</style>"""


# ---------------------------------------------------------------------
# 10. GRAPHIQUES ET RAPPORTS
# ---------------------------------------------------------------------
def graphique(donnees, tr):
    d4 = donnees[tr["symbole"]]["df"]
    dd = d4 if tr["_tf"] == "4h" else reech_1d(d4)
    f = tr["_f"]
    t_s, t_f = dd.index[f["S"]], dd.index[f["fin"]]
    a_ts = min(t_s - (t_f - t_s) * 0.4 - pd.Timedelta(days=2), min(z["ts"] for z in tr["_zones"]) - pd.Timedelta(days=3))
    b_ts = max(tr["date_sortie"], t_f) + (t_f - t_s) * 0.4 + pd.Timedelta(days=4)
    d = d4[(d4.index >= a_ts) & (d4.index <= b_ts)]
    if tr["_tf"] == "1d" or (b_ts - a_ts).days > 120:     # fenêtre longue : affichage en Daily pour rester lisible
        d = reech_1d(d)
    x = np.arange(len(d))
    pos = lambda ts: int(np.searchsorted(d.index.values, ts.to_datetime64()))
    fig, ax = plt.subplots(figsize=(11, 4.8), dpi=85)
    col = np.where(d["close"].values >= d["open"].values, "#1D9E75", "#D85A30")
    ax.vlines(x, d["low"], d["high"], color=col, linewidth=0.7)
    ax.bar(x, np.abs(d["close"] - d["open"]), bottom=np.minimum(d["close"], d["open"]), color=col, width=0.7)
    i_dd = np.arange(f["S"], f["fin"] + 1)
    xs_ = [pos(dd.index[k]) for k in i_dd]
    ax.plot(xs_, Uf(f, i_dd), color="black", lw=1.5); ax.plot(xs_, Lf(f, i_dd), color="black", lw=1.5)
    xf, xso = pos(t_f), pos(tr["date_sortie"])
    larg = max(xso, xf) - xf + 15
    ymax = d["high"].max()
    for n_, z in enumerate(tr["_zones"], 1):
        xz = pos(z["ts"])                                   # le rectangle part de la bougie qui a créé le FVG
        ax.add_patch(plt.Rectangle((xz, z["bas"]), xf + larg - xz, z["haut"] - z["bas"], facecolor="#FAC775", alpha=0.45,
                                   edgecolor="#534AB7", lw=0.8))
        ax.text(xf + larg, (z["bas"] + z["haut"]) / 2, f" {n_} ({z['tf']}, {z['ts']:%d/%m/%y})", fontsize=7, va="center",
                color="#534AB7")
        ymax = max(ymax, z["haut"])
    ax.hlines(tr["stop"], xf, max(xso, xf + 5), color="#E24B4A", lw=1.3, label="Stop (ligne horizontale)")
    ax.scatter([pos(tr["date_entree"])], [tr["entree"]], marker="^", s=80, color="#185FA5", zorder=5, label="Entrée")
    ax.scatter([min(xso, len(d) - 1)], [d["close"].values[min(xso, len(d) - 1)]], marker="x", s=70, color="black",
               zorder=5, label="Sortie (fin du trade)")
    pmin = min(d["low"].min(), tr["stop"])
    ax.set_ylim(pmin - 0.04 * (ymax - pmin), ymax + 0.04 * (ymax - pmin))
    lab = [t.strftime("%d/%m/%y") for t in d.index]; pas = max(1, len(x) // 9)
    ax.set_xticks(x[::pas]); ax.set_xticklabels(lab[::pas], fontsize=8)
    ax.tick_params(axis="y", labelsize=8); ax.grid(alpha=0.2); ax.legend(fontsize=7, loc="upper left")
    titre = (f"{tr['paire']} · {tr['date_entree']:%d/%m/%y} · figure {tr['tf_figure']} {tr['taille']} · "
             f"{tr['nb_paliers']} palier(s) · {tr['paliers_atteints']} atteint(s)")
    titre += f" · fin : {tr['raison']}"
    if MODE == "validation":
        titre += f" · {tr['pct'] * 100:+.1f} %"
    if not tr["btc"]:
        titre += " · BTC baissier (non pris)"
    ax.set_title(titre, fontsize=10)
    return png(fig)

def section_cryptos(donnees, T):
    h = ["<p class='note'>Droites noires = figure vue par le script · rectangles numérotés = les paliers (FVG ouverts, 4H ou Daily) · "
         "ligne rouge = stop horizontal · triangle = entrée · croix = fin du trade (la raison est dans le titre : stop, paliers atteints, "
         "durée max = 60 j en 4H / 120 j en Daily, ou en cours = trade toujours ouvert aujourd'hui). Un FVG à moitié comblé reste un palier "
         "(on vise la partie encore ouverte). Les setups écartés par le filtre BTC sont montrés aussi.</p>"]
    TM = T[T["sortie_type"] == PRINCIPALE] if len(T) else T
    for sym in CRYPTOS_A_VOIR:
        g = TM[TM["symbole"] == sym].sort_values("date_entree", ascending=False).head(MAX_PAR_CRYPTO) if len(TM) else TM
        h.append(f"<h3>{sym} : {int((TM['symbole'] == sym).sum()) if len(TM) else 0} setups</h3>")
        if not len(g):
            h.append("<p>Aucun setup.</p>")
        for _, tr in g.sort_values("date_entree").iterrows():
            try:
                h.append(f"<img src='data:image/png;base64,{graphique(donnees, tr)}'>")
            except Exception as ex:
                h.append(f"<p class='note'>Graphique impossible : {ex}</p>")
    return "\n".join(h)

def rapport_visuel(donnees, T, IG, debut, fin):
    h = [f"<html><head><meta charset='utf-8'><title>Vérification visuelle</title>{CSS}</head><body>",
         "<h1>Vérification visuelle : figures, paliers FVG et stops</h1>",
         f"<p class='note'>Mode visuel · {debut:%d/%m/%Y} → {fin:%d/%m/%Y} · aucun résultat chiffré volontairement : "
         "on vérifie seulement que le script voit la même chose que toi. Setups écartés : "
         + " · ".join(f"{k} : {v}" for k, v in IG.items()) + ".</p>", section_cryptos(donnees, T), "</body></html>"]
    return "\n".join(h)

def rapport_validation(donnees, T, IG, coupure, debut, fin, filtre):
    maint = datetime.now(timezone.utc).strftime("%d/%m/%Y %H:%M UTC")
    h = [f"<html><head><meta charset='utf-8'><title>Validation 2022-2024</title>{CSS}</head><body>",
         f"<h1>Validation de ta méthode sur une période jamais vue ({debut:%d/%m/%Y} → {fin:%d/%m/%Y})</h1>"]
    src = pd.Series([d_["source"] for d_ in donnees.values()]).value_counts().to_dict()
    h.append(f"<p class='note'>Généré le {maint} · {len(donnees)} cryptos du top 50 actuel ({', '.join(f'{k} : {v}' for k, v in src.items())}) · "
             f"« année 1 » = avant le {coupure:%d/%m/%Y} · % par trade (mise fixe), frais {FRAIS_PAR_COTE * 100:.1f} % par ordre · "
             f"trades ouverts comptés au cours actuel · filtre BTC {'actif' if filtre else 'INDISPONIBLE'} · setups écartés : "
             + " · ".join(f"{k} : {v}" for k, v in IG.items()) + ".</p>")
    if len(T) == 0:
        h.append("<p>Aucun trade.</p></body></html>"); return "\n".join(h)
    TB = T[T["btc"]]
    P = TB[(TB["sortie_type"] == PRINCIPALE) & (TB["tf_figure"] == "Daily")]
    h.append("<h2>En bref</h2><div class='resume'><ul>")
    h.append(f"<li><b>Règle principale</b> (figures Daily · paliers égaux au milieu de chaque FVG · stop horizontal · BTC haussier) : "
             f"<b>{P['pct'].mean() * 100:+.2f} %</b> par trade sur {len(P)} trades ({(P['pct'] > 0).mean():.0%} gagnants, "
             f"risque moyen {P['risque'].mean() * 100:.1f} %) → {verdict(P)}.</li>" if len(P) else "<li>Aucun trade pour la règle principale.</li>")
    g4 = TB[(TB["sortie_type"] == PRINCIPALE) & (TB["tf_figure"] == "4H")]
    if len(g4):
        h.append(f"<li>Figures 4H, mêmes règles (exploratoire) : {g4['pct'].mean() * 100:+.2f} % par trade ({len(g4)}) → {verdict(g4)}.</li>")
    for nom in SORTIES[1:]:
        g = TB[(TB["sortie_type"] == nom) & (TB["tf_figure"] == "Daily")]
        if len(g):
            h.append(f"<li>Daily · {nom} (exploratoire) : {g['pct'].mean() * 100:+.2f} % par trade ({len(g)}).</li>")
    h.append("</ul></div>")
    h.append("<p class='note'>Solide = positif sur les 2 moitiés de la période ET fourchette de confiance à 90 % au-dessus de 0. "
             "Rappel : l'univers est le top 50 ACTUEL, donc des cryptos qui ont survécu ; le résultat peut en être un peu flatté.</p>")
    h.append("<div class='box'><b>Règles figées le 01/12/2026</b> · Figure = canal ou biseau sur les mèches (détection validée visuellement), 4H ou Daily. "
             "Setup si au moins un FVG baissier ouvert (4H formé dans les 50 j, Daily dans les 250 j) au-dessus de l'entrée et si la bougie de cassure "
             "n'a pas déjà atteint le 1er. Paliers = FVG ouverts au-dessus, fusionnés s'ils se chevauchent, ≥ 0,5 ATR, 5 au maximum. "
             "Entrée à l'ouverture après la clôture de cassure. Stop = ligne horizontale au niveau de la droite basse à la cassure, clôture "
             f"4H ou Daily selon la figure. Durée max 60 j (4H) / 120 j (Daily). Frais {FRAIS_PAR_COTE * 100:.1f} % par ordre.</div>")
    h.append("<h2>1. Toutes les sorties, par unité de temps (BTC haussier)</h2>" +
             table(TB.rename(columns={"tf_figure": "Figure", "sortie_type": "Sortie"}), ["Figure", "Sortie"]))
    if len(P):
        h.append("<h2>2. Règle principale en détail</h2>")
        h.append("<h3>Par taille de figure</h3>" + table(P.rename(columns={"taille": "Taille"}), ["Taille"]))
        h.append("<h3>Par nombre de paliers disponibles</h3>" +
                 table(P.assign(Paliers=P["nb_paliers"].astype(str) + " palier(s)"), ["Paliers"]))
        Pt = T[(T["sortie_type"] == PRINCIPALE) & (T["tf_figure"] == "Daily")]
        h.append("<h3>Avec et sans filtre BTC</h3>" + table(Pt.assign(BTC=np.where(Pt["btc"], "BTC haussier", "BTC baissier")), ["BTC"]))
        fig, ax = plt.subplots(figsize=(9, 3.4), dpi=85)
        g = P.sort_values("date_sortie")
        ax.plot(g["date_sortie"], (g["pct"] * 100).cumsum(), color="#534AB7")
        ax.axvline(coupure, color="#888", ls=":", lw=1); ax.axhline(0, color="#888", lw=0.8); ax.grid(alpha=0.2)
        ax.set_title("Règle principale : gain cumulé en % (mise fixe) · pointillé = milieu de la période", fontsize=10)
        h.append(f"<img src='data:image/png;base64,{png(fig)}'>")
        att = P["paliers_atteints"] / P["nb_paliers"]
        h.append(f"<p class='note'>En moyenne, {att.mean():.0%} des paliers disponibles sont atteints avant la fin du trade.</p>")
    h.append("<h2>3. Tes cryptos</h2>" + section_cryptos(donnees, T))
    h.append("</body></html>")
    return "\n".join(h)

# ---------------------------------------------------------------------
# 11. LANCEMENT
# ---------------------------------------------------------------------
def lancer(donnees=None):
    print(f"MODE = {MODE}")
    if donnees is None:
        if os.path.exists(CACHE) and time.time() - os.path.getmtime(CACHE) < CACHE_HEURES * 3600:
            donnees = charger_donnees(None)
        else:
            print("Récupération du top CoinGecko...")
            coins = top_coingecko(TOP_N)
            if MODE == "visuel":                         # mode visuel : seulement tes cryptos (+ BTC pour le filtre)
                coins = [c_ for c_ in coins if c_["symbol"] in CRYPTOS_A_VOIR + ["BTC"]]
            donnees = charger_donnees(coins)
    if MODE == "visuel":
        donnees = {k: v for k, v in donnees.items() if k in CRYPTOS_A_VOIR + ["BTC"]}
    print(f"\nAnalyse de {len(donnees)} cryptos...")
    T, IG, coupure, debut, fin, filtre = lancer_analyse(donnees)
    print(f"Lignes de trades : {len(T)} · setups écartés : {IG}")
    if MODE == "visuel":
        html = rapport_visuel(donnees, T, IG, debut, fin)
        nom = os.path.join(DOSSIER, f"verification_visuelle_{datetime.now():%Y%m%d_%H%M}.html")
    else:
        html = rapport_validation(donnees, T, IG, coupure, debut, fin, filtre)
        nom = os.path.join(DOSSIER, f"validation_2022_2024_{datetime.now():%Y%m%d_%H%M}.html")
        if len(T):
            T.drop(columns=["_f", "_zones"]).to_csv(nom.replace(".html", "_trades.csv"), index=False)
    with open(nom, "w", encoding="utf-8") as f:
        f.write(html)
    print("Rapport :", nom)
    try:
        from google.colab import files
        files.download(nom)
    except Exception:
        pass
    return T


# ---------------------------------------------------------------------
# 12. COMPARAISON AVEC DES ACHATS AU HASARD (mêmes cryptos, même période, même état de BTC)
#   A = « hasard, même durée »  : achat à une date au hasard, revente après la même durée que le vrai trade
#   B = « hasard, mêmes sorties » : achat à une date au hasard, MÊME stop (en %) et MÊMES paliers (en %) que le vrai trade
#   Ta méthode bat le hasard si son gain moyen dépasse au moins 95 % des tirages B.
# ---------------------------------------------------------------------
NB_TIRAGES = 100

GROUPES_HASARD = [("Figures Daily · BTC haussier (règle principale)", "Daily", True, 100),
                  ("Figures Daily · BTC baissier", "Daily", False, 100),
                  ("Figures 4H · BTC haussier", "4H", True, 100),
                  ("Figures 4H · BTC baissier", "4H", False, 100)]

def comparer_hasard(donnees, T, btc, groupes=None):
    rng = np.random.default_rng(42)
    debut, fin = periode()
    prep = {}
    for sym, info in donnees.items():
        d4 = info["df"]; idx = d4.index
        ok = np.where((idx >= debut) & (idx <= fin))[0]
        ok = ok[ok < len(idx) - 1]
        if btc is not None:
            etat = btc.reindex(idx[ok].floor("D")).values == 1.0
        else:
            etat = np.ones(len(ok), bool)
        prep[sym] = (tuple(d4[k].values for k in ("open", "high", "low", "close")), idx, ok[etat], ok[~etat])
    P = T[T["sortie_type"] == PRINCIPALE]
    lignes = []
    for nom, tfg, etat_btc, nb_t in (groupes or GROUPES_HASARD):
        g = P[(P["tf_figure"] == tfg) & (P["btc"] == etat_btc)]
        if len(g) < 5:
            continue
        print(f"  {nom} : {len(g)} trades x {nb_t} tirages...")
        A, B = [], []
        for _ in range(nb_t):
            ra, rb = [], []
            for _, tr in g.iterrows():
                D4, idx, ok_h, ok_b = prep[tr["symbole"]]
                pool = ok_h if etat_btc else ok_b
                if len(pool) == 0:
                    continue
                x0 = int(rng.choice(pool)); o, h, l, c = D4
                e = o[x0]
                nb = max(1, int(tr["x_sortie"] - tr["x0"]))
                ra.append(perf(e, c[min(x0 + nb, len(c) - 1)]))
                zs = tr["_zones"]; n_ = len(zs)
                cibles = [(e * ((z["bas"] + z["haut"]) / 2) / tr["entree"], 1 / n_) for z in zs]
                duree = DUREE_MAX_4H if tfg == "4H" else DUREE_MAX_1D
                rb.append(simuler(D4, idx, x0, e, e * (1 - tr["risque"]), cibles, duree, tfg == "Daily")[1])
            A.append(np.mean(ra)); B.append(np.mean(rb))
        A, B = np.array(A), np.array(B)
        vrai = g["pct"].mean()
        battus = (B < vrai).mean()
        lignes.append({"Groupe": nom, "Trades": len(g), "Ta méthode": f"{vrai * 100:+.2f} %",
                       "Hasard, même durée": f"{A.mean() * 100:+.2f} % ({np.percentile(A, 5) * 100:+.1f} / {np.percentile(A, 95) * 100:+.1f})",
                       "Hasard, mêmes sorties": f"{B.mean() * 100:+.2f} % ({np.percentile(B, 5) * 100:+.1f} / {np.percentile(B, 95) * 100:+.1f})",
                       "Tirages battus": f"{battus:.0%}",
                       "Verdict": "<span class='bon'>bat le hasard</span>" if battus >= 0.95 else
                                  ("<span class='neutre'>un peu mieux, pas prouvé</span>" if battus >= 0.75 else
                                   "<span class='mauvais'>pas mieux que le hasard</span>")})
    return pd.DataFrame(lignes)

def lancer_hasard(donnees=None):
    global MODE
    MODE = "validation"
    if donnees is None:
        if os.path.exists(CACHE) and time.time() - os.path.getmtime(CACHE) < CACHE_HEURES * 3600:
            donnees = charger_donnees(None)
        else:
            print("Récupération du top CoinGecko...")
            donnees = charger_donnees(top_coingecko(TOP_N))
    print(f"\nAnalyse de {len(donnees)} cryptos (mêmes règles que la validation)...")
    T, IG, coupure, debut, fin, filtre = lancer_analyse(donnees)
    print("Tirages au hasard...")
    R = comparer_hasard(donnees, T, filtre_btc(donnees))
    h = [f"<html><head><meta charset='utf-8'><title>Ta méthode contre le hasard</title>{CSS}</head><body>",
         f"<h1>Ta méthode contre des achats au hasard ({debut:%d/%m/%Y} → {fin:%d/%m/%Y})</h1>",
         f"<p class='note'>{len(donnees)} cryptos du top 50 actuel · sortie principale (paliers égaux au milieu) · {NB_TIRAGES} tirages par groupe · "
         "chaque vrai trade a un « jumeau » au hasard : même crypto, même état de BTC, date d'achat tirée au hasard dans la période. "
         "Entre parenthèses : fourchette à 90 % des tirages.</p>",
         "<div class='box'><b>Hasard, même durée</b> : on achète au hasard et on revend après la même durée que ton trade "
         "(mesure ce que le marché donnait tout seul).<br><b>Hasard, mêmes sorties</b> : on achète au hasard avec le même stop et les "
         "mêmes paliers, en %, que ton trade (mesure si ta figure apporte quelque chose).<br><b>Tirages battus</b> : part des tirages "
         "« mêmes sorties » dont le gain moyen est inférieur au tien. 95 % ou plus = ta méthode bat le hasard.</div>",
         R.to_html(index=False, classes="t", escape=False) if len(R) else "<p>Pas assez de trades.</p>", "</body></html>"]
    nom = os.path.join(DOSSIER, f"methode_contre_hasard_{datetime.now():%Y%m%d_%H%M}.html")
    with open(nom, "w", encoding="utf-8") as f:
        f.write("\n".join(h))
    print("Rapport :", nom)
    try:
        from google.colab import files
        files.download(nom)
    except Exception:
        pass
    return R


# ---------------------------------------------------------------------
# 13. TEST ÉLARGI : CRYPTOS CLASSÉES 51 À 200 (jamais vues), MÊMES RÈGLES, MÊME PÉRIODE
# ---------------------------------------------------------------------
NB_NOUVELLES = 150
GROUPES_ELARGI = [("Figures Daily · BTC haussier (règle principale)", "Daily", True, 100),
                  ("Figures Daily · BTC baissier", "Daily", False, 100),
                  ("Figures 4H · BTC haussier", "4H", True, 30)]

def deja_testees():
    """Les 50 cryptos du 1er test : reprises du cache de la validation s'il est encore là."""
    import glob
    for f in glob.glob(os.path.join(DOSSIER, "cache_bougies_4h_validation_*top50*.pkl")):
        try:
            with open(f, "rb") as fh:
                return set(pickle.load(fh).keys()), True
        except Exception:
            pass
    return None, False

def lancer_elargi():
    global MODE, CACHE, TOP_N
    MODE = "validation"
    CACHE = os.path.join(DOSSIER, f"cache_bougies_4h_validation_{JOURS_HISTO}j_rang51-200_c{BOUGIES_CHAUFFE}.pkl")
    if os.path.exists(CACHE) and time.time() - os.path.getmtime(CACHE) < CACHE_HEURES * 3600:
        donnees = charger_donnees(None)
    else:
        print("Récupération du top 250 CoinGecko...")
        coins = top_coingecko(250)
        vus, ok_cache = deja_testees()
        if ok_cache:
            print(f"  {len(vus)} cryptos du 1er test exclues (lues dans le cache de la validation)")
        else:
            # sans le cache : on refait le choix du 1er test (les 50 premières disponibles sur les exchanges)
            print("  cache de la validation absent : on recalcule la liste des 50 du 1er test")
            bn = binance_paires(); mx = ccxt_init("mexc"); ok_ = ccxt_init("okx")
            dispo = [c_ for c_ in coins if c_["symbol"] in bn or (mx and f"{c_['symbol']}/USDT" in mx.markets)
                     or (ok_ and f"{c_['symbol']}/USDC" in ok_.markets)]
            vus = set(c_["symbol"] for c_ in dispo[:50])
        nouvelles = [c_ for c_ in coins if c_["symbol"] not in vus]
        btc = [c_ for c_ in coins if c_["symbol"] == "BTC"]
        TOP_N = NB_NOUVELLES + 1
        donnees = charger_donnees(btc + nouvelles)
    nouv = [k for k in donnees if k != "BTC"]
    print(f"\nAnalyse de {len(nouv)} nouvelles cryptos (+ BTC pour le filtre)...")
    T, IG, coupure, debut, fin, filtre = lancer_analyse(donnees)
    T = T[T["symbole"] != "BTC"] if len(T) else T
    print("Tirages au hasard...")
    R = comparer_hasard(donnees, T, filtre_btc(donnees), GROUPES_ELARGI)
    P = T[(T["sortie_type"] == PRINCIPALE) & (T["btc"]) & (T["tf_figure"] == "Daily")] if len(T) else T
    rangs = sorted(donnees[k]["rank"] for k in nouv if donnees[k]["rank"])
    h = [f"<html><head><meta charset='utf-8'><title>Test élargi rangs 51-200</title>{CSS}</head><body>",
         f"<h1>Ta méthode sur {len(nouv)} cryptos jamais vues ({debut:%d/%m/%Y} → {fin:%d/%m/%Y})</h1>",
         f"<p class='note'>Cryptos du classement CoinGecko actuel, rangs {rangs[0] if rangs else '?'} à {rangs[-1] if rangs else '?'}, "
         "sans celles du 1er test · règles strictement identiques (rien n'a été modifié) · BTC pour le filtre uniquement · "
         "setups écartés : " + " · ".join(f"{k} : {v}" for k, v in IG.items()) + ".</p>"]
    h.append("<h2>En bref</h2><div class='resume'><ul>")
    if len(P):
        h.append(f"<li><b>Règle principale</b> (Daily · paliers égaux au milieu · BTC haussier) : <b>{P['pct'].mean() * 100:+.2f} %</b> "
                 f"par trade sur {len(P)} trades ({(P['pct'] > 0).mean():.0%} gagnants, risque moyen {P['risque'].mean() * 100:.1f} %) → {verdict(P)}.</li>")
        r0 = R[R["Groupe"].str.contains("principale")] if len(R) else R
        if len(r0):
            h.append(f"<li>Contre le hasard (mêmes sorties) : {r0['Hasard, mêmes sorties'].iloc[0]} · tirages battus : "
                     f"<b>{r0['Tirages battus'].iloc[0]}</b> → {r0['Verdict'].iloc[0]}.</li>")
    else:
        h.append("<li>Aucun trade pour la règle principale.</li>")
    h.append("<li>Pour mémoire, sur le top 50 : +10,44 % par trade (53 trades), 96 % des tirages battus.</li></ul></div>")
    if len(T):
        TP = T[T["sortie_type"] == PRINCIPALE]
        h.append("<h2>1. Résultats (sortie principale)</h2>" + table(
            TP.assign(Figure=TP["tf_figure"], BTC=np.where(TP["btc"], "BTC haussier", "BTC baissier")), ["Figure", "BTC"]))
        TD = T[(T["btc"]) & (T["tf_figure"] == "Daily")]
        h.append("<h2>2. Les 6 sorties, figures Daily, BTC haussier</h2>" + table(TD.rename(columns={"sortie_type": "Sortie"}), ["Sortie"]))
    h.append("<h2>3. Contre le hasard</h2>")
    h.append("<div class='box'><b>Hasard, même durée</b> : achat au hasard, revente après la même durée. "
             "<b>Hasard, mêmes sorties</b> : achat au hasard avec le même stop et les mêmes paliers en %. "
             "<b>Tirages battus</b> ≥ 95 % = ta méthode bat le hasard.</div>")
    h.append(R.to_html(index=False, classes="t", escape=False) if len(R) else "<p>Pas assez de trades.</p>")
    h.append("</body></html>")
    nom = os.path.join(DOSSIER, f"test_elargi_rangs51-200_{datetime.now():%Y%m%d_%H%M}.html")
    with open(nom, "w", encoding="utf-8") as f:
        f.write("\n".join(h))
    csv = nom.replace(".html", "_trades.csv")
    if len(T):
        T.drop(columns=["_f", "_zones"]).to_csv(csv, index=False)
    print("Rapport :", nom)
    try:
        from google.colab import files
        files.download(nom)
        if len(T):
            files.download(csv)
    except Exception:
        pass
    return T, R



# ---------------------------------------------------------------------
# 14. FILTRES RSI ET VOLUME (définis le 01/12/2026 AVANT tout calcul)
#   Divergence RSI : dans la figure, le dernier creux (pivot bas) est plus bas que le creux précédent,
#                    mais le RSI 14 y est plus haut. Calculé sur l'unité de temps de la figure.
#   Volume         : volume de la bougie de cassure >= 1,5 x la moyenne des 20 bougies précédentes.
#   Exploration : 01/12/2022 → 30/11/2024 (déjà vu) · Validation : 01/12/2024 → 30/11/2026 (aucun chiffre vu)
#   Critère fixé à l'avance : un filtre est utile s'il fait mieux que la règle de base sur la validation
#   ET bat le hasard (>= 95 % des tirages).
# ---------------------------------------------------------------------
PERIODES = {"Exploration (déc. 2022 → nov. 2024, déjà vue)": ("2022-12-01", "2024-11-30"),
            "Validation (déc. 2024 → nov. 2026, jamais vue)": ("2024-12-01", "2026-11-30")}
VOLUME_X = 1.5
PERIODE_FORCEE = None

def periode():
    if PERIODE_FORCEE is not None:
        return PERIODE_FORCEE
    maint = datetime.now(timezone.utc)
    if MODE == "visuel":
        return pd.Timestamp(maint - timedelta(days=730)), pd.Timestamp(maint)
    return pd.Timestamp(VALIDATION[0], tz="UTC"), pd.Timestamp(VALIDATION[1], tz="UTC") + pd.Timedelta(hours=23)

def rsi(c, n=14):
    d = np.diff(c, prepend=c[0])
    up = pd.Series(np.maximum(d, 0)).ewm(alpha=1 / n, adjust=False).mean()
    dn = pd.Series(np.maximum(-d, 0)).ewm(alpha=1 / n, adjust=False).mean()
    return (100 - 100 / (1 + up / dn.replace(0, np.nan))).fillna(50).values

def ajouter_filtres(donnees, T):
    cache = {}
    div, vol = [], []
    for _, tr in T.iterrows():
        cle = (tr["symbole"], tr["_tf"])
        if cle not in cache:
            d4 = donnees[tr["symbole"]]["df"]
            dd = d4 if tr["_tf"] == "4h" else reech_1d(d4)
            cache[cle] = (dd["high"].values, dd["low"].values, rsi(dd["close"].values), dd["volume"].values)
        h, l, r, v = cache[cle]
        f = tr["_f"]; S, fin, K = f["S"], f["fin"], f["K"]
        _, pl = pivots(h[:fin + 1], l[:fin + 1], K)
        creux = [j for j in pl if S <= j <= fin - K]          # creux confirmés avant la cassure (pas de regard vers le futur)
        div.append(len(creux) >= 2 and l[creux[-1]] < l[creux[-2]] and r[creux[-1]] > r[creux[-2]])
        moy = v[max(0, fin - 20):fin].mean() if fin > 0 else np.nan
        vol.append(bool(moy > 0 and v[fin] >= VOLUME_X * moy))
    T = T.copy(); T["div_rsi"] = div; T["volume_fort"] = vol
    return T

def tableau_filtres(P):
    lignes = []
    for nom, g in [("Règle de base (tous les trades)", P),
                   ("Avec divergence RSI", P[P["div_rsi"]]), ("Sans divergence RSI", P[~P["div_rsi"]]),
                   ("Avec volume fort", P[P["volume_fort"]]), ("Sans volume fort", P[~P["volume_fort"]]),
                   ("Divergence RSI + volume fort", P[P["div_rsi"] & P["volume_fort"]])]:
        l_ = {"Groupe": nom, **ligne(g)}
        if len(g):
            l_["Gain total (100 USDT/trade)"] = f"{g['pct'].sum() * 100:+.0f} USDT"
            l_["Verdict"] = verdict(g)
        lignes.append(l_)
    return pd.DataFrame(lignes).to_html(index=False, classes="t", escape=False)

def lancer_filtres(donnees=None):
    global MODE, PERIODE_FORCEE
    MODE = "validation"
    if donnees is None:
        if os.path.exists(CACHE) and time.time() - os.path.getmtime(CACHE) < CACHE_HEURES * 3600:
            donnees = charger_donnees(None)
        else:
            print("Récupération du top CoinGecko...")
            donnees = charger_donnees(top_coingecko(TOP_N))
    btc = filtre_btc(donnees)
    h = [f"<html><head><meta charset='utf-8'><title>Filtres RSI et volume</title>{CSS}</head><body>",
         "<h1>Filtres divergence RSI et volume sur ta méthode (top 50)</h1>",
         f"<p class='note'>{len(donnees)} cryptos · figures Daily · sortie principale (paliers égaux au milieu) · BTC haussier · "
         "« année 1 / 2 » = 1re et 2e moitié de chaque période · gain total = somme des gains avec 100 USDT par trade.</p>",
         "<div class='box'><b>Filtres définis avant le calcul</b> · Divergence RSI : dernier creux de la figure plus bas que le précédent, "
         f"RSI 14 plus haut (Daily). Volume fort : bougie de cassure ≥ {VOLUME_X} × la moyenne des 20 bougies précédentes.<br>"
         "<b>Critère fixé à l'avance</b> : un filtre est utile s'il fait mieux que la règle de base sur la période de validation "
         "ET bat le hasard (≥ 95 % des tirages). L'exploration seule ne suffit pas.</div>"]
    resume = []
    for k, (nom, (a, b)) in enumerate(PERIODES.items(), 1):
        PERIODE_FORCEE = (pd.Timestamp(a, tz="UTC"), pd.Timestamp(b, tz="UTC") + pd.Timedelta(hours=23))
        print(f"\n{nom} : analyse...")
        T, IG, coupure, debut, fin, filtre = lancer_analyse(donnees)
        if not len(T):
            h.append(f"<h2>{k}. {nom}</h2><p>Aucun trade.</p>"); continue
        P = T[(T["sortie_type"] == PRINCIPALE) & (T["tf_figure"] == "Daily") & (T["btc"])]
        P = ajouter_filtres(donnees, P)
        h.append(f"<h2>{k}. {nom}</h2>" + tableau_filtres(P))
        print("  tirages au hasard...")
        lignes = []
        for nom_g, g in [("Règle de base", P), ("Avec divergence RSI", P[P["div_rsi"]]), ("Avec volume fort", P[P["volume_fort"]])]:
            R = comparer_hasard(donnees, g, btc, [(nom_g, "Daily", True, NB_TIRAGES)])
            if len(R):
                lignes.append(R.iloc[0])
        if lignes:
            h.append("<h3>Contre le hasard (mêmes sorties)</h3>" +
                     pd.DataFrame(lignes).to_html(index=False, classes="t", escape=False))
        P.drop(columns=["_f", "_zones"]).to_csv(os.path.join(DOSSIER, f"filtres_periode{k}_trades.csv"), index=False)
    h.append("<p class='note'>Les trades en cours au 01/12/2026 sont comptés au cours actuel. Un filtre retire des trades : "
             "regarde aussi le gain total, pas seulement le gain par trade.</p></body></html>")
    nom = os.path.join(DOSSIER, f"filtres_rsi_volume_{datetime.now():%Y%m%d_%H%M}.html")
    with open(nom, "w", encoding="utf-8") as f:
        f.write("\n".join(h))
    print("Rapport :", nom)
    try:
        from google.colab import files
        files.download(nom)
    except Exception:
        pass



# =====================================================================
# 15. DÉTECTION EN DIRECT (PAPER TRADING) · figures DAILY · top 200
#   Règle retenue : figure Daily cassée par le haut · paliers égaux au milieu de chaque FVG ouvert (4H et Daily)
#   · stop horizontal (clôture Daily sous la ligne) · durée max 120 jours.
#   Affiché pour info (pas de filtre) : BTC haussier/baissier, divergence RSI, volume fort.
#   À lancer chaque jour après 2 h (heure de Paris), une fois la bougie Daily clôturée.
# =====================================================================
TOP_N          = int(os.environ.get("TOP_N", "500"))
JOURS_HISTO    = 140            # 120 j de suivi des trades + marge
BOUGIES_CHAUFFE = 1800          # ≈ 300 jours avant (grandes figures, FVG Daily anciens)
DEBUT_PAPER    = "2026-12-01"   # début du paper trading : les trades entrés depuis cette date sont comptés
CACHE_HEURES   = 2
MODE           = "validation"   # (titres des graphiques avec résultat)
CACHE = os.path.join(DOSSIER, f"cache_direct_top{TOP_N}_{datetime.now(timezone.utc):%Y%m%d}.pkl")

def figures(df, tf, jusqu_a_la_fin=False):
    o, h, l, c = (df[k].values for k in ("open", "high", "low", "close"))
    a = atr(df)
    tout = []
    for ech in ECHELLES[tf]:
        for w in detecter_echelle(o, h, l, c, a, ech, tf):
            w["taille"], w["tf"] = ech["nom"], tf
            tout.append(w)
    sig = []
    for f in tout:
        if f["issue"] != "cassure haussière" or (f["fin"] + 1 >= len(c) and not jusqu_a_la_fin):
            continue
        dedans = False
        for g in tout:
            if g["K"] > f["K"] and g["t_det"] < f["fin"] <= g["fin"] and g["S"] <= f["S"]:
                if abs(f["su"] / f["h_r"]) < PENTE_DISTINCTE * abs(g["su"] / g["h_r"]):
                    dedans = True; break
        if not dedans:
            sig.append(f)
    sig.sort(key=lambda f: -f["K"])
    gard = []
    for f in sig:
        if not any(abs(f["fin"] - g["fin"]) <= 3 and min(f["fin"], g["fin"]) - max(f["S"], g["S"]) > 0.5 * (f["fin"] - f["S"])
                   for g in gard):
            gard.append(f)
    return sorted(gard, key=lambda f: f["fin"])

def jours_complets(d4):
    """On s'arrête à la dernière bougie Daily CLÔTURÉE (minuit UTC)."""
    fin_jour = d4.index[-1].floor("D") + pd.Timedelta(days=1)
    if d4.index[-1] + pd.Timedelta(hours=4) < fin_jour:          # la journée en cours n'est pas finie
        d4 = d4[d4.index < d4.index[-1].floor("D")]
    return d4

def infos_filtres(d1, f):
    h, l, v = d1["high"].values, d1["low"].values, d1["volume"].values
    r = rsi(d1["close"].values)
    S, fin, K = f["S"], f["fin"], f["K"]
    _, pl = pivots(h[:fin + 1], l[:fin + 1], K)
    creux = [j for j in pl if S <= j <= fin - K]
    div = len(creux) >= 2 and l[creux[-1]] < l[creux[-2]] and r[creux[-1]] > r[creux[-2]]
    moy = v[max(0, fin - 20):fin].mean() if fin > 0 else np.nan
    return bool(div), bool(moy > 0 and v[fin] >= VOLUME_X * moy)

def nouveaux_signaux(donnees, btc):
    res = []
    for sym, info in donnees.items():
        d4 = jours_complets(info["df"]); d1 = reech_1d(d4)
        if len(d1) < 60:
            continue
        a4, a1 = atr(d4), atr(d1)
        for f in figures(d1, "1d", jusqu_a_la_fin=True):
            if f["fin"] != len(d1) - 1:                           # cassure sur la dernière bougie Daily clôturée
                continue
            ts_cass = d1.index[f["fin"]]; e = d1["close"].values[-1]   # entrée ≈ ouverture du jour = clôture d'hier
            stop = Lf(f, f["fin"])
            if stop >= e:
                continue
            zones = paliers(d4, d1, a4, a1, ts_cass - pd.Timedelta(hours=1), ts_cass - pd.Timedelta(days=1), e)
            if not zones or d1["high"].values[-1] >= zones[0]["bas"]:
                continue
            div, vol = infos_filtres(d1, f)
            ts_e = ts_cass + pd.Timedelta(days=1)
            res.append(dict(symbole=sym, paire=info["paire"], source=info["source"], tf_figure="Daily", taille=f["taille"],
                            forme=f["forme"], btc=btc_ok(btc, ts_e), date_entree=ts_e, entree=e, stop=stop,
                            risque=(e - stop) / e, nb_paliers=len(zones), _zones=zones, _f=f, _tf="1d",
                            date_sortie=d4.index[-1], paliers_atteints=0, raison="nouveau signal", pct=0.0,
                            div_rsi=div, volume_fort=vol))
    return pd.DataFrame(res)

def trades_suivis(donnees, btc):
    debut = pd.Timestamp(datetime.now(timezone.utc)) - pd.Timedelta(days=JOURS_HISTO)
    fin = pd.Timestamp(datetime.now(timezone.utc))
    T = []
    for sym, info in donnees.items():
        info2 = dict(info, df=jours_complets(info["df"]))
        t_, _ = analyser(sym, info2, debut, fin, btc)
        T += [t for t in t_ if t["tf_figure"] == "Daily" and t["sortie_type"] == PRINCIPALE]
    T = pd.DataFrame(T)
    if len(T):
        fl = [infos_filtres(reech_1d(jours_complets(donnees[r["symbole"]]["df"])), r["_f"]) for _, r in T.iterrows()]
        T["div_rsi"] = [a for a, _ in fl]; T["volume_fort"] = [b for _, b in fl]
        T["cours"] = [donnees[s]["df"]["close"].values[-1] for s in T["symbole"]]
    return T

def oui(x): return "oui" if x else "-"
def fmt(p): return f"{p:.6g}"

def table_signaux(N):
    L = []
    for _, r in N.iterrows():
        L.append({"Crypto": r["paire"], "Source": r["source"], "BTC": "haussier" if r["btc"] else "<b>baissier</b>",
                  "Entrée (≈)": fmt(r["entree"]), "Stop (clôture Daily sous)": fmt(r["stop"]), "Risque": f"{r['risque'] * 100:.1f} %",
                  "Paliers (milieu, part égale)": " · ".join(f"{fmt((z['bas'] + z['haut']) / 2)} (+{((z['bas'] + z['haut']) / 2 / r['entree'] - 1) * 100:.0f} %)"
                                                            for z in r["_zones"]),
                  "Div. RSI": oui(r["div_rsi"]), "Volume fort": oui(r["volume_fort"]), "Figure": f"{r['taille']} · {r['forme']}"})
    return pd.DataFrame(L).to_html(index=False, classes="t", escape=False)

def table_en_cours(E):
    L = []
    for _, r in E.sort_values("date_entree").iterrows():
        mil = [(z["bas"] + z["haut"]) / 2 for z in r["_zones"]]
        k = int(r["paliers_atteints"])
        L.append({"Crypto": r["paire"], "Entrée le": f"{r['date_entree']:%d/%m/%y}", "Prix d'entrée": fmt(r["entree"]),
                  "Cours": fmt(r["cours"]), "Latent": f"{(r['cours'] / r['entree'] - 1) * 100:+.1f} %",
                  "Stop": fmt(r["stop"]), "Paliers atteints": f"{k} / {len(mil)}",
                  "Prochain palier": fmt(mil[k]) if k < len(mil) else "-", "Résultat si clôture maintenant": f"{r['pct'] * 100:+.1f} %",
                  "BTC à l'entrée": "haussier" if r["btc"] else "<b>baissier</b>", "Div. RSI": oui(r["div_rsi"]),
                  "Volume fort": oui(r["volume_fort"]), "Jours": f"{r['nb_heures'] / 24:.0f} / 120"})
    return pd.DataFrame(L).to_html(index=False, classes="t", escape=False)

def bilan(C):
    L = []
    for nom, g in [("BTC haussier (règle retenue)", C[C["btc"]]), ("BTC baissier (pour info)", C[~C["btc"]]),
                   ("Avec divergence RSI", C[C["div_rsi"]]), ("Avec volume fort", C[C["volume_fort"]])]:
        if len(g):
            L.append({"Groupe": nom, "Trades": len(g), "Réussite": f"{(g['pct'] > 0).mean():.0%}",
                      "Gain moyen": f"{g['pct'].mean() * 100:+.2f} %", "Gain total (100 USDT/trade)": f"{g['pct'].sum() * 100:+.0f} USDT"})
    return pd.DataFrame(L).to_html(index=False, classes="t") if L else "<p>Pas encore de trade terminé.</p>"

def lancer_direct(donnees=None):
    if donnees is None:
        if os.path.exists(CACHE) and time.time() - os.path.getmtime(CACHE) < CACHE_HEURES * 3600:
            donnees = charger_donnees(None)
        else:
            print("Récupération du top CoinGecko...")
            donnees = charger_donnees(top_coingecko(TOP_N))
    btc = filtre_btc(donnees)
    maint = datetime.now(timezone.utc)
    etat_btc = btc_ok(btc, pd.Timestamp(maint)) if btc is not None else None
    print("\nNouveaux signaux...")
    N = nouveaux_signaux(donnees, btc)
    print("Suivi des trades...")
    T = trades_suivis(donnees, btc)
    E = T[T["raison"] == "en cours"] if len(T) else T
    C = T[(T["raison"] != "en cours") & (T["date_entree"] >= pd.Timestamp(DEBUT_PAPER, tz="UTC"))] if len(T) else T
    h = [f"<html><head><meta charset='utf-8'><title>Signaux du {maint:%d/%m/%Y}</title>{CSS}</head><body>",
         f"<h1>Ta méthode · signaux du {maint:%d/%m/%Y}</h1>",
         f"<p class='note'>{len(donnees)} cryptos (top {TOP_N}) · figures Daily · dernière bougie Daily clôturée prise en compte · "
         f"BTC aujourd'hui : <b>{'haussier' if etat_btc else 'baissier'}</b> (clôture d'hier vs SMA 50).</p>",
         "<div class='box'><b>Règle</b> : entrée à l'ouverture du jour · vendre une part égale au milieu de chaque palier · "
         "stop = clôture Daily sous la ligne rouge · 120 jours maximum. Ne prendre que si <b>BTC haussier</b> (les signaux BTC baissier sont "
         "affichés pour info : sur 2022-2026 ils n'ont pas fait mieux que le hasard). Div. RSI et volume fort : pour info, non filtrés.</div>"]
    h.append(f"<h2>1. Nouveaux signaux ({len(N)})</h2>")
    if len(N):
        N = N.sort_values("btc", ascending=False)
        h.append(table_signaux(N))
        for _, r in N.iterrows():
            try:
                h.append(f"<img src='data:image/png;base64,{graphique(donnees, r)}'>")
            except Exception as ex:
                h.append(f"<p class='note'>Graphique impossible ({r['paire']}) : {ex}</p>")
    else:
        h.append("<p>Aucune cassure de figure Daily hier.</p>")
    h.append(f"<h2>2. Trades en cours ({len(E)})</h2>" + (table_en_cours(E) if len(E) else "<p>Aucun.</p>"))
    h.append(f"<h2>3. Bilan du paper trading (trades entrés depuis le {pd.Timestamp(DEBUT_PAPER):%d/%m/%Y} et terminés)</h2>" +
             (bilan(C) if len(C) else "<p>Pas encore de trade terminé.</p>"))
    if len(C):
        h.append("<h3>Détail</h3>" + pd.DataFrame([{
            "Crypto": r["paire"], "Entrée": f"{r['date_entree']:%d/%m/%y}", "Sortie": f"{r['date_sortie']:%d/%m/%y}",
            "Fin": r["raison"], "Paliers": f"{r['paliers_atteints']} / {r['nb_paliers']}", "Résultat": f"{r['pct'] * 100:+.1f} %",
            "BTC": "haussier" if r["btc"] else "baissier"} for _, r in C.sort_values("date_sortie").iterrows()]).to_html(index=False, classes="t"))
    h.append("<p class='note'>Le suivi est recalculé chaque jour à partir des cours : les trades en cours et le bilan suivent exactement "
             "les règles du backtest (part égale au milieu de chaque palier, stop sur clôture Daily).</p></body></html>")
    nom = os.path.join(DOSSIER, f"signaux_{maint:%Y%m%d}.html")
    with open(nom, "w", encoding="utf-8") as f:
        f.write("\n".join(h))
    print(f"\nNouveaux signaux : {len(N)} · trades en cours : {len(E)} · terminés depuis le début : {len(C)}")
    print("Rapport :", nom)
    try:
        from google.colab import files
        files.download(nom)
    except Exception:
        pass
    return N, E, C



# =====================================================================
# 16. SCAN AUTOMATIQUE (GitHub Actions) + NOTIFICATIONS NTFY
#   Chaque nuit après la clôture Daily : nouveaux signaux, paliers atteints, fins de trade.
#   Le canal ntfy est lu dans le secret NTFY_TOPIC (le même que S2). Les titres commencent par « Biseau ».
# =====================================================================
import json
TF_FIGURES = ("1d",)                     # en direct : seulement les figures Daily (règle retenue)
DOSSIER = "data"
os.makedirs(DOSSIER, exist_ok=True)
CACHE = os.path.join(DOSSIER, "_cache_biseau.pkl")
ETAT = os.path.join(DOSSIER, "biseau_etat.json")
NTFY = os.environ.get("NTFY_TOPIC", "").strip()
# Notifications (réglées dans scan_biseau.yml) : par défaut, seulement les signaux d'entrée (conformes et hors règle)
NOTIF_SUIVI = os.environ.get("NOTIF_SUIVI", "0") == "1"          # paliers atteints et fins de trade
NOTIF_PROCHE = os.environ.get("NOTIF_PROCHE", "0") == "1"        # alertes « cassure proche » / « à confirmer »
NOTIF_BTC = os.environ.get("NOTIF_BTC", "0") == "1"              # BTC repasse haussier / baissier
ALERTE_PROCHE_PCT = float(os.environ.get("ALERTE_PROCHE_PCT", "3"))   # alerte « cassure proche » si le cours est à moins de X % du niveau

def ntfy(titre, texte, prio=3, tags=None):
    print(f"[notif p{prio}] {titre}\n   {texte}")
    if not NTFY:
        return
    try:
        requests.post("https://ntfy.sh/", json={"topic": NTFY, "title": titre, "message": texte,
                                                "priority": prio, "tags": tags or []}, timeout=20)
    except Exception as e:
        print("  ! ntfy :", e)

def ident(sym, ts):
    return f"{sym}_{pd.Timestamp(ts):%Y%m%d}"

# ---------------------------------------------------------------------
# NOTE DU TRADE (ajoutée le 01/12/2026 · indicative, pas encore validée par un backtest)
#   Chance d'atteindre un palier selon sa distance à l'entrée (mesurée : top 50, figures Daily, BTC haussier, 2022-2026).
#   Potentiel pondéré = moyenne des paliers (part égale) de « distance × chance d'être atteint ».
#   Ratio = potentiel pondéré / risque (distance du stop). ★★★ si ≥ 1 · ★★ si ≥ 0,5 · ★ sinon.
# ---------------------------------------------------------------------
PROBA_DISTANCE = [(3, 0.95), (7, 0.92), (15, 0.76), (30, 0.62), (1e9, 0.42)]

def notation(e, stop, milieux):
    risque = (e - stop) / e * 100
    if not milieux or risque <= 0:
        return None, None, None
    pot = 0.0
    for m in milieux:
        d = (m / e - 1) * 100
        p = next(p_ for lim, p_ in PROBA_DISTANCE if d < lim)
        pot += p * d / len(milieux)
    ratio = pot / risque
    return round(pot, 1), round(ratio, 2), (3 if ratio >= 1 else 2 if ratio >= 0.5 else 1)

def etoiles(n):
    return "★" * int(n) + "☆" * (3 - int(n)) if n else "-"

def texte_note(e, stop, milieux):
    pot, ratio, n = notation(e, stop, milieux)
    if n is None:
        return ""
    return f"Note {etoiles(n)} : potentiel pondéré +{pot:.1f} % pour un risque de {(e - stop) / e * 100:.1f} % (ratio {ratio:.2f})\n"

def texte_signal(r):
    pal = " · ".join(f"{fmt((z['bas'] + z['haut']) / 2)} (+{((z['bas'] + z['haut']) / 2 / r['entree'] - 1) * 100:.0f} %)" for z in r["_zones"])
    note = texte_note(r["entree"], r["stop"], [(z["bas"] + z["haut"]) / 2 for z in r["_zones"]])
    return (note + f"Entrée ≈ {fmt(r['entree'])} (ouverture du jour)\nStop : clôture Daily sous {fmt(r['stop'])} (−{r['risque'] * 100:.1f} %)\n"
            f"Paliers (part égale) : {pal}\nDiv. RSI : {oui(r['div_rsi'])} · Volume fort : {oui(r['volume_fort'])} · "
            f"figure {r['taille']}")

def scan_auto():
    if os.path.exists(CACHE):
        os.remove(CACHE)                                # toujours des bougies fraîches
    print("Récupération du top CoinGecko...")
    donnees = charger_donnees(top_coingecko(TOP_N))
    btc = filtre_btc(donnees)
    maint = datetime.now(timezone.utc)
    etat_btc = btc_ok(btc, pd.Timestamp(maint)) if btc is not None else None
    N = nouveaux_signaux(donnees, btc)
    T = trades_suivis(donnees, btc)
    premier = not os.path.exists(ETAT)
    etat = {"signaux": [], "suivi": {}, "btc": None} if premier else json.load(open(ETAT, encoding="utf-8"))
    debut_paper = pd.Timestamp(DEBUT_PAPER, tz="UTC")

    if premier:
        ntfy("Biseau : notifications en place",
             f"Scan Daily top {TOP_N} OK ({len(donnees)} cryptos). BTC aujourd'hui : {'haussier' if etat_btc else 'baissier'}. "
             f"{len(N)} nouveau(x) signal(aux).", 3, ["white_check_mark"])
    # 1. nouveaux signaux (conformes = BTC haussier en priorité haute)
    for _, r in N.sort_values("btc", ascending=False).iterrows() if len(N) else []:
        i = ident(r["symbole"], r["date_entree"])
        if i in etat["signaux"]:
            continue
        etat["signaux"].append(i)
        if r["btc"]:
            n_ = notation(r["entree"], r["stop"], [(z["bas"] + z["haut"]) / 2 for z in r["_zones"]])[2]
            rg = donnees.get(r["symbole"], {}).get("rank")
            ntfy(f"Biseau · #{rg} {r['paire']} · {etoiles(n_)} · ENTRÉE", texte_signal(r), 4, ["chart_with_upwards_trend"])
        else:
            n_ = notation(r["entree"], r["stop"], [(z["bas"] + z["haut"]) / 2 for z in r["_zones"]])[2]
            rg = donnees.get(r["symbole"], {}).get("rank")
            ntfy(f"Biseau · #{rg} {r['paire']} · {etoiles(n_)} (hors règle : BTC baissier)", texte_signal(r), 2, ["grey_exclamation"])
    # 2. suivi des trades du paper trading : paliers atteints et fins
    if len(T):
        for _, r in T[T["date_entree"] >= debut_paper].iterrows():
            i = ident(r["symbole"], r["date_entree"])
            prec = etat["suivi"].get(i, {"k": 0, "fini": False})
            k, fini = int(r["paliers_atteints"]), r["raison"] != "en cours"
            if NOTIF_SUIVI and not premier and not prec["fini"]:
                hors = "" if r["btc"] else " (hors règle)"
                if k > prec["k"] and not fini:
                    nb = k - prec["k"]
                    quoi = f"palier {k}/{r['nb_paliers']} atteint" if nb == 1 else f"paliers {prec['k'] + 1} à {k} (sur {r['nb_paliers']}) atteints"
                    ntfy(f"Biseau · {r['paire']} · {quoi}{hors}",
                         f"Vendre {nb / r['nb_paliers']:.0%} de la position de départ. Cours {fmt(r['cours'])} "
                         f"(entrée {fmt(r['entree'])}).", 3, ["moneybag"])
                if fini:
                    ntfy(f"Biseau · {r['paire']} · FIN : {r['raison']}{hors}",
                         f"Résultat {r['pct'] * 100:+.1f} % (frais compris) · {k}/{r['nb_paliers']} paliers · "
                         f"entré le {r['date_entree']:%d/%m/%y}.", 3, ["checkered_flag"])
            etat["suivi"][i] = {"k": k, "fini": bool(fini)}
    # 2 bis. alertes « cassure proche » (une seule par biseau et par jour), seulement s'il y a au moins un palier
    try:
        F = figures_en_formation(donnees, btc)
    except Exception as e:
        print("  ! figures en formation :", e); F = []
    aujourdhui = f"{maint:%Y-%m-%d}"
    alertes = {k: v for k, v in etat.get("alertes", {}).items() if v >= f"{(maint - timedelta(days=3)):%Y-%m-%d}"}
    for fg in F:
        if fg["nb_paliers"] < 1 or fg["distance_pct"] > ALERTE_PROCHE_PCT:
            continue
        cle = f"{fg['symbole']}|{fg['taille']}|{aujourdhui}"
        if cle in alertes:
            continue
        alertes[cle] = aujourdhui
        if premier or not NOTIF_PROCHE:
            continue
        au_dessus = fg["distance_pct"] <= 0
        hors = "" if etat_btc else " (BTC baissier : hors règle)"
        ntfy(f"Biseau · {fg['crypto']} · " + ("au-dessus du niveau, à confirmer" if au_dessus else "cassure proche") + hors,
             f"Cours {fmt(fg['cours'])} · niveau de cassure {fmt(fg['niveau_cassure'])} "
             f"({'+' if fg['distance_pct'] > 0 else ''}{fg['distance_pct']:.1f} %).\n"
             f"Signal seulement si la bougie Daily clôture au-dessus (vers 1 h, heure de Paris).\n"
             f"Si cassure : stop {fmt(fg['stop_si_cassure'])} (−{fg['risque_pct']:.1f} %), {fg['nb_paliers']} palier(s), "
             f"1er à +{fg['palier1_pct']:.0f} %.\nNote si cassure : {etoiles(fg.get('note'))} (ratio {fg.get('ratio')}).", 3, ["eyes"])
    etat["alertes"] = alertes

    # 3. changement d'état de BTC
    if NOTIF_BTC and etat.get("btc") is not None and etat_btc is not None and etat["btc"] != etat_btc:
        ntfy(f"Biseau · BTC repasse {'haussier' if etat_btc else 'baissier'}",
             "Les nouveaux signaux sont " + ("conformes à la règle." if etat_btc else "hors règle tant que BTC reste sous sa SMA 50."),
             3, ["warning"])
    etat["btc"] = etat_btc
    etat["signaux"] = etat["signaux"][-500:]
    json.dump(etat, open(ETAT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)

    # rapport complet (même contenu que le notebook) + résumé json
    E = T[T["raison"] == "en cours"] if len(T) else T
    C = T[(T["raison"] != "en cours") & (T["date_entree"] >= debut_paper)] if len(T) else T
    try:
        h = [f"<html><head><meta charset='utf-8'><title>Biseau {maint:%d/%m/%Y}</title>{CSS}</head><body>",
             f"<h1>Biseau · scan du {maint:%d/%m/%Y %H:%M} UTC</h1>",
             f"<p class='note'>BTC : <b>{'haussier' if etat_btc else 'baissier'}</b> · {len(donnees)} cryptos.</p>",
             f"<h2>Nouveaux signaux ({len(N)})</h2>" + (table_signaux(N) if len(N) else "<p>Aucun.</p>"),
             f"<h2>Trades en cours ({len(E)})</h2>" + (table_en_cours(E) if len(E) else "<p>Aucun.</p>"),
             "<h2>Bilan du paper trading</h2>" + (bilan(C) if len(C) else "<p>Pas encore de trade terminé.</p>"), "</body></html>"]
        open(os.path.join(DOSSIER, "biseau_rapport.html"), "w", encoding="utf-8").write("\n".join(h))
    except Exception as e:
        print("  ! rapport :", e)
    simple = lambda D: [{k: (str(v) if isinstance(v, (pd.Timestamp, datetime)) else v) for k, v in r.items()
                         if not k.startswith("_") and isinstance(v, (str, int, float, bool, pd.Timestamp, np.floating, np.integer, np.bool_))}
                        for r in D.to_dict("records")] if len(D) else []
    json.dump({"scan": str(maint), "btc_haussier": etat_btc, "nouveaux": simple(N), "en_cours": simple(E), "termines": simple(C)},
              open(os.path.join(DOSSIER, "biseau_latest.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=str)
    try:
        exporter_tableau(donnees, btc, etat_btc, N, E, C, maint, F)
    except Exception as e:
        print("  ! export tableau de bord :", e)
    if os.path.exists(CACHE):
        os.remove(CACHE)
    print(f"Fini : {len(N)} nouveau(x) signal(aux), {len(E)} trade(s) en cours, {len(C)} terminé(s).")


# ---------------------------------------------------------------------
# 17. FIGURES EN FORMATION (pas encore cassées) + EXPORT POUR LE TABLEAU DE BORD
# ---------------------------------------------------------------------
def figures_en_formation(donnees, btc):
    res = []
    for sym, info in donnees.items():
        d4 = jours_complets(info["df"]); d1 = reech_1d(d4)
        if len(d1) < 60:
            continue
        o, h, l, c = (d1[k].values for k in ("open", "high", "low", "close"))
        a1, a4 = atr(d1), atr(d4)
        tout = []
        for ech in ECHELLES["1d"]:
            for w in detecter_echelle(o, h, l, c, a1, ech, "1d"):
                if w["issue"] == "en cours":
                    w["taille"] = ech["nom"]; tout.append(w)
        garde = []
        for f in sorted(tout, key=lambda f: -f["K"]):        # figure contenue dans une plus grande : écartée (sauf 2x plus pentue)
            if any(g["S"] <= f["S"] and abs(f["su"] / f["h_r"]) < PENTE_DISTINCTE * abs(g["su"] / g["h_r"]) for g in garde):
                continue
            garde.append(f)
        t = len(c) - 1
        cours = info["df"]["close"].values[-1]
        for f in garde:
            niveau = Uf(f, t + 1) + CASSURE_ATR * a1[t]         # clôture Daily d'aujourd'hui au-dessus = cassure
            stop = Lf(f, t + 1)
            if stop <= 0 or niveau <= 0:
                continue
            zones = paliers(d4, d1, a4, a1, d4.index[-1], d1.index[-1], niveau)
            mil = [(z["bas"] + z["haut"]) / 2 for z in zones]
            div, _ = infos_filtres(d1, dict(f, fin=t))
            r6 = lambda x: float(f"{float(x):.6g}")
            debuts_z = [int(np.searchsorted(d1.index.values, z["ts"].floor("D").to_datetime64())) for z in zones]
            a0 = max(0, t - 250, min([f["S"] - 15] + [i_ - 3 for i_ in debuts_z]))
            jour = lambda i: f"{(d1.index[i] if i < len(d1) else d1.index[-1] + pd.Timedelta(days=i - len(d1) + 1)):%Y-%m-%d}"
            debut4 = min([d1.index[f["S"]]] + [z["ts"] for z in zones])
            graphe = {"bougies": [[jour(i), r6(o[i]), r6(h[i]), r6(l[i]), r6(c[i])] for i in range(a0, t + 1)],
                      "bougies_4h": bougies_4h(info["df"], debut4),
                      "ligne_haut": [[jour(f["S"]), r6(Uf(f, f["S"]))], [jour(t + 1), r6(Uf(f, t + 1))]],
                      "ligne_bas": [[jour(f["S"]), r6(Lf(f, f["S"]))], [jour(t + 1), r6(Lf(f, t + 1))]],
                      "zones": [{"bas": r6(z["bas"]), "haut": r6(z["haut"]), "tf": z["tf"], "debut": f"{z['ts']:%Y-%m-%d}", "debut_ts": f"{z['ts']:%Y-%m-%dT%H:%M}"} for z in zones]}
            res.append({"graphe": graphe, "crypto": info["paire"], "symbole": sym, "rang": info.get("rank"), "taille": f["taille"], "forme": f["forme"],
                        "debut": f"{d1.index[f['S']]:%Y-%m-%d}", "jours": int(t - f["S"]), "cours": float(cours),
                        "niveau_cassure": float(niveau), "distance_pct": round((niveau / cours - 1) * 100, 2),
                        "stop_si_cassure": float(stop), "risque_pct": round((niveau - stop) / niveau * 100, 1),
                        "nb_paliers": len(zones), "palier1_pct": round((mil[0] / niveau - 1) * 100, 1) if mil else None,
                        "dernier_palier_pct": round((mil[-1] / niveau - 1) * 100, 1) if mil else None,
                        "paliers": " · ".join(fmt(m) for m in mil), "div_rsi": bool(div),
                        "contacts": int(f["contacts_haut"] + f["contacts_bas"])})
            pot, ratio, note = notation(niveau, stop, mil)
            res[-1].update({"potentiel_pct": pot, "ratio": ratio, "note": note})
    return sorted(res, key=lambda r: r["distance_pct"])

_CACHE_D1 = {}
def bougies_4h(df4, debut_ts, jours_max=90):
    """Bougies 4H clôturées depuis debut_ts (au plus jours_max jours) jusqu'à maintenant."""
    r6 = lambda x: float(f"{float(x):.6g}")
    a = max(pd.Timestamp(debut_ts) - pd.Timedelta(days=2), df4.index[-1] - pd.Timedelta(days=jours_max))
    d = df4[df4.index >= a]
    return [[f"{t:%Y-%m-%dT%H:%M}", r6(o), r6(h), r6(l), r6(c)] for t, o, h, l, c in
            zip(d.index, d["open"].values, d["high"].values, d["low"].values, d["close"].values)]

def graphe_trade(donnees, r):
    """Bougies Daily de la figure jusqu'à aujourd'hui + droites jusqu'à la cassure, entrée, stop, paliers (depuis leur bougie)."""
    sym = r["symbole"]
    if sym not in _CACHE_D1:
        _CACHE_D1[sym] = reech_1d(jours_complets(donnees[sym]["df"]))
    d1 = _CACHE_D1[sym]
    f = r["_f"]; zones = r["_zones"]
    o, h, l, c = (d1[k].values for k in ("open", "high", "low", "close"))
    t = len(d1) - 1
    if f["fin"] > t:
        return None
    r6 = lambda x: float(f"{float(x):.6g}")
    jour = lambda i: f"{d1.index[min(i, t)]:%Y-%m-%d}"
    debuts_z = [int(np.searchsorted(d1.index.values, z["ts"].floor("D").to_datetime64())) for z in zones]
    a0 = max(0, t - 300, min([f["S"] - 15] + [i_ - 3 for i_ in debuts_z]))
    sortie = None
    if "date_sortie" in r and r.get("raison") not in ("en cours", "nouveau signal"):
        sortie = [f"{pd.Timestamp(r['date_sortie']):%Y-%m-%d}", None]
    debut4 = min([d1.index[f["S"]]] + [z["ts"] for z in zones])
    return {"bougies": [[jour(i), r6(o[i]), r6(h[i]), r6(l[i]), r6(c[i])] for i in range(a0, t + 1)],
            "bougies_4h": bougies_4h(donnees[sym]["df"], debut4),
            "ligne_haut": [[jour(f["S"]), r6(Uf(f, f["S"]))], [jour(f["fin"]), r6(Uf(f, f["fin"]))]],
            "ligne_bas": [[jour(f["S"]), r6(Lf(f, f["S"]))], [jour(f["fin"]), r6(Lf(f, f["fin"]))]],
            "zones": [{"bas": r6(z["bas"]), "haut": r6(z["haut"]), "tf": z["tf"], "debut": f"{z['ts']:%Y-%m-%d}", "debut_ts": f"{z['ts']:%Y-%m-%dT%H:%M}"} for z in zones],
            "entree": [f"{pd.Timestamp(r['date_entree']):%Y-%m-%d}", r6(r["entree"])], "stop": r6(r["stop"]),
            "cassure": jour(f["fin"]), "sortie": sortie}

def lignes_trades(D, statut, donnees=None):
    out = []
    for _, r in (D.iterrows() if len(D) else []):
        mil = [(z["bas"] + z["haut"]) / 2 for z in r["_zones"]]
        k = int(r.get("paliers_atteints", 0) or 0)
        cours = float(r["cours"]) if "cours" in r and pd.notna(r.get("cours")) else float(r["entree"])
        out.append({"crypto": r["paire"], "symbole": r["symbole"],
                    "rang": (donnees[r["symbole"]].get("rank") if donnees is not None and r["symbole"] in donnees else None),
                    "statut": statut, "btc": "haussier" if r["btc"] else "baissier",
                    "conforme": bool(r["btc"]), "date_entree": f"{r['date_entree']:%Y-%m-%d}",
                    "date_sortie": f"{r['date_sortie']:%Y-%m-%d}" if statut == "terminé" else None,
                    "entree": float(r["entree"]), "stop": float(r["stop"]), "risque_pct": round(float(r["risque"]) * 100, 1),
                    "cours": cours, "latent_pct": round((cours / r["entree"] - 1) * 100, 1),
                    "nb_paliers": int(r["nb_paliers"]), "paliers_atteints": k,
                    "prochain_palier": float(mil[k]) if k < len(mil) else None,
                    "paliers": " · ".join(fmt(m) for m in mil),
                    "palier1_pct": round((mil[0] / r["entree"] - 1) * 100, 1) if mil else None,
                    "resultat_pct": round(float(r["pct"]) * 100, 2), "fin": r["raison"],
                    "jours": int(round(float(r.get("nb_heures", 0) or 0) / 24)), "taille": r["taille"],
                    "div_rsi": bool(r.get("div_rsi", False)), "volume_fort": bool(r.get("volume_fort", False))})
        pot, ratio, note = notation(float(r["entree"]), float(r["stop"]), mil)
        out[-1].update({"potentiel_pct": pot, "ratio": ratio, "note": note})
        if donnees is not None:
            try:
                out[-1]["graphe"] = graphe_trade(donnees, r)
            except Exception as e:
                print("  ! graphe", r["symbole"], e)
    return out

def exporter_tableau(donnees, btc, etat_btc, N, E, C, maint, F=None):
    if F is None:
        F = figures_en_formation(donnees, btc)
    if len(N):
        N = N.assign(cours=N["entree"])
    fichiers = {"biseau_figures.json": F,
                "biseau_signaux.json": lignes_trades(N, "nouveau", donnees),
                "biseau_en_cours.json": lignes_trades(E, "en cours", donnees),
                "biseau_termines.json": lignes_trades(C, "terminé", donnees),
                "biseau_info.json": [{"scan_utc": f"{maint:%Y-%m-%d %H:%M}", "btc": "haussier" if etat_btc else "baissier",
                                      "nb_cryptos": len(donnees), "debut_paper": DEBUT_PAPER, "figures_en_formation": len(F)}]}
    for nom, rows in fichiers.items():
        json.dump(rows, open(os.path.join(DOSSIER, nom), "w", encoding="utf-8"), ensure_ascii=False, indent=0, default=str)
    print(f"Tableau de bord : {len(F)} figure(s) en formation exportée(s).")

if __name__ == "__main__":
    scan_auto()
