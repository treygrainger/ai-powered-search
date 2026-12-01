"""
Helpers for the Query Understanding labs (RetroTech).

Everything "boring" lives here: finding/downloading the data, a tiny in-memory
BM25 engine, a tiny in-memory Semantic Knowledge Graph, implicit judgments from
signals, and evaluation metrics. The interesting query-understanding code lives
in the notebooks themselves.

Nothing here needs Solr/OpenSearch running, so the labs also work in Colab.
"""
import html
import json
import math
import os
import re
import subprocess
import tarfile
import unicodedata
import urllib.error
import urllib.request
from collections import defaultdict

import numpy as np
import pandas as pd
from scipy import sparse
from sklearn.feature_extraction.text import CountVectorizer

RETROTECH_RAW = "https://github.com/ai-powered-search/retrotech/raw/master"
LAB_DATA_DIR = os.environ.get("QU_LAB_DATA_DIR", "data/query-understanding")

# Places the main AIPS notebooks have usually already extracted RetroTech to
_CANDIDATE_DIRS = ["data/retrotech", "../data/retrotech", "../../data/retrotech",
                   "/tmp/notebooks/data/retrotech", LAB_DATA_DIR]

MEDIA_FORMATS = {"dvd": "dvd", "cd": "cd", "blu-ray disc": "blu ray", "blu-ray": "blu ray",
                 "vinyl": "vinyl", "umd": "umd", "hd dvd": "hd dvd"}


# --------------------------------------------------------------------------
# Data
# --------------------------------------------------------------------------
def _find_or_download(file_name, tar_name):
    for d in _CANDIDATE_DIRS:
        path = os.path.join(d, file_name)
        if os.path.isfile(path):
            return path
    os.makedirs(LAB_DATA_DIR, exist_ok=True)
    tar_path = os.path.join(LAB_DATA_DIR, tar_name)
    if not os.path.isfile(tar_path):
        print(f"Downloading {tar_name} from the RetroTech repo...")
        urllib.request.urlretrieve(f"{RETROTECH_RAW}/{tar_name}", tar_path)
    with tarfile.open(tar_path, "r:gz") as tar:
        tar.extractall(LAB_DATA_DIR)
    return os.path.join(LAB_DATA_DIR, file_name)


WANDS_RAW = "https://github.com/wayfair/WANDS/raw/main/dataset"


def load_wands():
    """The Wayfair ANnotation DataSet: products, queries, and human relevance labels."""
    paths = {}
    for name in ("product", "query", "label"):
        candidates = [os.path.join(d, f"{name}.csv") for d in
                      ("data/wands", "../data/wands", "../../data/wands", os.path.join(LAB_DATA_DIR, "wands"))]
        path = next((c for c in candidates if os.path.isfile(c)), None)
        if path is None:
            path = os.path.join(LAB_DATA_DIR, "wands", f"{name}.csv")
            os.makedirs(os.path.dirname(path), exist_ok=True)
            print(f"Downloading WANDS {name}.csv ...")
            urllib.request.urlretrieve(f"{WANDS_RAW}/{name}.csv", path)
        paths[name] = path
    products = pd.read_csv(paths["product"], sep="\t").fillna("")
    queries = pd.read_csv(paths["query"], sep="\t").fillna("")
    labels = pd.read_csv(paths["label"], sep="\t")
    return products, queries, labels


def clean_text(text):
    if text is None or (isinstance(text, float) and math.isnan(text)):
        return ""
    text = html.unescape(str(text))
    text = text.replace("Â ", " ").replace(" ", " ").replace("Â", "")
    text = text.replace("®", "").replace("™", "")  # ® ™
    return re.sub(r"\s+", " ", text).strip()


def load_products():
    """RetroTech products: upc, name, manufacturer, short/long description.

    Adds two "free" structured fields that the product name format gives us
    without any model: `title_brand` (the "Brand - " prefix) and
    `media_format` (DVD / CD / Blu-ray / ... suffix).
    """
    path = _find_or_download("products.csv", "products.tgz")
    df = pd.read_csv(path, dtype=str, escapechar="\\", skipinitialspace=True)
    for col in df.columns:
        df[col] = df[col].map(clean_text)
    df = df.drop_duplicates("upc").reset_index(drop=True)
    df.loc[df.manufacturer.str.lower().isin(["unknown", ""]), "manufacturer"] = ""

    parts = df.name.str.split(" - ")
    suffix = parts.str[-1].str.lower().str.strip()
    df["media_format"] = suffix.map(MEDIA_FORMATS).fillna("")
    df["is_media"] = df.media_format != ""
    first = parts.str[0].str.strip()
    df["title_brand"] = np.where((parts.str.len() > 1) & (first.str.lower() == df.manufacturer.str.lower()),
                                 first, "")
    return df


def load_signals():
    path = _find_or_download("signals.csv", "signals.tgz")
    return pd.read_csv(path, dtype=str)


def build_judgments(signals, min_weight=3, action_weights=None):
    """Implicit relevance judgments from user behavior.

    For every query, sum the weighted actions (click / add-to-cart / purchase)
    on each product that followed that query. Returns
    {query: {upc: weight}} keeping products with weight >= min_weight.
    """
    action_weights = action_weights or {"click": 1, "add-to-cart": 3, "purchase": 5}
    queries = signals[signals.type == "query"][["query_id", "target"]]
    queries = queries.rename(columns={"target": "query"})
    queries["query"] = queries["query"].str.lower().str.strip()
    actions = signals[signals.type != "query"][["query_id", "type", "target"]]
    joined = actions.merge(queries, on="query_id")
    joined["weight"] = joined.type.map(action_weights).fillna(0)
    totals = joined.groupby(["query", "target"]).weight.sum().reset_index()
    totals = totals[totals.weight >= min_weight]
    judgments = defaultdict(dict)
    for q, upc, w in totals.itertuples(index=False):
        judgments[q][upc] = float(w)
    return dict(judgments), queries["query"].value_counts()


# --------------------------------------------------------------------------
# Text normalization (shared by index + query side so they always agree)
# --------------------------------------------------------------------------
_TOKEN = re.compile(r"[a-z0-9]+(?:[.\-'][a-z0-9]+)*")


NO_SINGULAR = {"series", "species", "windows", "philips", "news", "lens", "bose", "beats", "jeans", "pants"}


IRREGULAR_SINGULAR = {"lenses": "lens", "glasses": "glasses", "accessories": "accessory", "shelves": "shelf",
                      "knives": "knife", "leaves": "leaf"}


def singularize(token):
    if token in NO_SINGULAR:
        return token
    if token in IRREGULAR_SINGULAR:
        return IRREGULAR_SINGULAR[token]
    if len(token) > 4 and token.endswith(("sses", "xes", "ches", "shes", "zes")):
        return token[:-2]
    if len(token) > 3 and token.endswith("ies"):
        return token[:-3] + "y"
    if len(token) > 3 and token.endswith("s") and not token.endswith(("ss", "us", "is")):
        return token[:-1]
    return token


def _strip_accents(text):
    return "".join(c for c in unicodedata.normalize("NFKD", text) if not unicodedata.combining(c))


def tokenize(text):
    text = _strip_accents(str(text or "")).lower().replace("-", " ")
    return [singularize(t) for t in _TOKEN.findall(text)]


def normalize(text):
    return " ".join(tokenize(text))


# --------------------------------------------------------------------------
# A tiny BM25 engine
# --------------------------------------------------------------------------
class BM25Index:
    def __init__(self, texts, k1=1.2, b=0.75):
        self.vectorizer = CountVectorizer(tokenizer=tokenize, lowercase=False, token_pattern=None)
        tf = self.vectorizer.fit_transform(texts).tocsc().astype(np.float32)
        n_docs = tf.shape[0]
        doc_len = np.asarray(tf.sum(axis=1)).ravel()
        df = np.diff(tf.indptr)
        self.idf = np.log(1 + (n_docs - df + 0.5) / (df + 0.5)).astype(np.float32)
        tf = tf.tocoo()
        denom = tf.data + k1 * (1 - b + b * doc_len[tf.row] / doc_len.mean())
        weights = tf.data * (k1 + 1) / denom
        self.matrix = sparse.csc_matrix((weights, (tf.row, tf.col)), shape=tf.shape)
        self.vocab = self.vectorizer.vocabulary_
        self.n_docs = n_docs

    def term_ids(self, text):
        return [self.vocab[t] for t in tokenize(text) if t in self.vocab]

    def score(self, text, boost=1.0):
        ids = self.term_ids(text)
        if not ids:
            return np.zeros(self.n_docs, dtype=np.float32)
        return boost * np.asarray(self.matrix[:, ids] @ self.idf[ids]).ravel()

    def match_all(self, text):
        """Boolean AND match of all query terms -> boolean mask."""
        ids = self.term_ids(text)
        if not ids or len(ids) < len(tokenize(text)):
            return np.zeros(self.n_docs, dtype=bool)
        hits = (self.matrix[:, ids] > 0).astype(np.int32).sum(axis=1)
        return np.asarray(hits).ravel() == len(ids)


def top_k(scores, k=10, mask=None):
    """Indexes of the k best-scoring docs (score > 0), optionally within a mask.

    Scores are rounded and ties broken by document order, so results are identical on every machine
    (RetroTech has many identically-titled products, and float noise would otherwise reorder ties)."""
    s = np.round(scores.astype(np.float64), 4)
    if mask is not None:
        s[~mask] = -np.inf
    s[s <= 0] = -np.inf
    k = min(k, int(np.isfinite(s).sum()))
    if k == 0:
        return []
    candidates = np.argpartition(-s, k - 1)[:k]
    threshold = s[candidates].min()
    candidates = np.where(s >= threshold)[0]  # include every doc tied with the k-th score
    order = np.lexsort((candidates, -s[candidates]))
    return [int(i) for i in candidates[order][:k]]


# --------------------------------------------------------------------------
# A tiny Semantic Knowledge Graph
# --------------------------------------------------------------------------
def _sigmoid_helper(t, shift, scale):
    return (t + shift) / (scale + np.abs(t + shift))


def normalize_relatedness(z):
    """Squash a z-score into (-1, 1) the same way Solr's relatedness() does."""
    return np.round(0.2 * (_sigmoid_helper(z, -80, 50) + _sigmoid_helper(z, -30, 30) +
                           _sigmoid_helper(z, 0, 30) + _sigmoid_helper(z, 30, 30) +
                           _sigmoid_helper(z, 80, 50)), 4)


class SemanticKnowledgeGraph:
    """Each field is a (docs x values) 0/1 matrix. A node in the graph is a set
    of documents (the foreground); an edge weight is how much more often a value
    appears in the foreground than in the whole collection (the background).
    """

    def __init__(self, fields):
        # fields: {field_name: list (one per doc) of lists of values}
        self.fields = {}
        for name, values_per_doc in fields.items():
            vec = CountVectorizer(analyzer=lambda vals: vals, binary=True)
            matrix = vec.fit_transform(values_per_doc).tocsc().astype(np.float32)
            vocab = np.array(vec.get_feature_names_out(), dtype=object)
            self.fields[name] = (vocab, matrix, {v: i for i, v in enumerate(vocab)})
        self.n_docs = next(iter(self.fields.values()))[1].shape[0]

    def docs_with(self, field, value, narrower=None):
        """Docs whose `field` contains `value`. With narrower="suffix", also values ending in it
        ("headphone" matches "earbud headphone"); with narrower="prefix", also values starting with it
        ("ipad" matches "ipad 2")."""
        vocab, matrix, index = self.fields[field]
        ids = [index[value]] if value in index else []
        if narrower == "suffix":
            ids += [i for i, v in enumerate(vocab) if v.endswith(" " + value)]
        elif narrower == "prefix":
            ids += [i for i, v in enumerate(vocab) if v.startswith(value + " ")]
        if not ids:
            return np.zeros(self.n_docs, dtype=bool)
        return np.asarray(matrix[:, ids].sum(axis=1)).ravel() > 0

    def relatedness(self, foreground, field, limit=10, min_occurrences=2, values=None):
        """Score values of `field` against a foreground doc set (boolean mask).
        Returns a list of (value, relatedness, foreground_count)."""
        vocab, matrix, index = self.fields[field]
        n_fg = int(foreground.sum())
        if n_fg == 0:
            return []
        fg_counts = np.asarray(matrix[foreground].sum(axis=0)).ravel()
        bg_prob = np.asarray(matrix.sum(axis=0)).ravel() / self.n_docs
        z = (fg_counts - n_fg * bg_prob) / np.sqrt(n_fg * bg_prob * (1 - bg_prob) + 1e-12)
        scores = normalize_relatedness(z)
        if values is not None:
            ids = [index[v] for v in values if v in index]
            return [(vocab[i], float(scores[i]), int(fg_counts[i])) for i in ids]
        candidates = np.where(fg_counts >= min_occurrences)[0]
        best = candidates[np.argsort(-scores[candidates])][:limit]
        return [(vocab[i], float(scores[i]), int(fg_counts[i])) for i in best]


# --------------------------------------------------------------------------
# Metrics
# --------------------------------------------------------------------------
def ndcg_at_k(ranked_upcs, judged, k=10):
    gains = [judged.get(u, 0.0) for u in ranked_upcs[:k]]
    dcg = sum(g / math.log2(i + 2) for i, g in enumerate(gains))
    ideal = sorted(judged.values(), reverse=True)[:k]
    idcg = sum(g / math.log2(i + 2) for i, g in enumerate(ideal))
    return dcg / idcg if idcg else 0.0


def precision_at_k(ranked_upcs, judged, k=10):
    return sum(1 for u in ranked_upcs[:k] if u in judged) / k


# --------------------------------------------------------------------------
# Small-LLM client (any OpenAI-compatible endpoint: Ollama, vLLM, LM Studio, OpenAI)
# --------------------------------------------------------------------------
# One default for every lab. Override with the LLM_MODEL env var, or by setting LLM_MODEL in a notebook.
# Other good small models: qwen2.5:3b, llama3.2:3b, gemma3:4b, phi4-mini. With OpenAI: gpt-5.4-mini.
DEFAULT_LLM_MODEL = os.environ.get("LLM_MODEL") or "qwen3:4b"


def get_llm_client(base_url=None, api_key=None):
    """Defaults to a local Ollama server. From inside the course Docker container
    the host machine is reachable as host.docker.internal.

    Override with env vars, e.g. for OpenAI:
        LLM_BASE_URL=https://api.openai.com/v1  LLM_API_KEY=sk-...  LLM_MODEL=gpt-5.4-mini
    """
    from openai import OpenAI
    base_url = base_url or os.environ.get("LLM_BASE_URL", "http://host.docker.internal:11434/v1")
    api_key = api_key or os.environ.get("LLM_API_KEY") or os.environ.get("OPENAI_API_KEY") or "ollama"
    return OpenAI(base_url=base_url, api_key=api_key)


def _is_ollama(client):
    return os.environ.get("LLM_PROVIDER", "").lower() == "ollama" or ":11434" in str(client.base_url)


def _ollama_structured(client, model, messages, schema, temperature):
    """Ollama's native /api/chat: JSON-schema-constrained output with thinking turned OFF.

    Thinking models like Qwen3 otherwise write hundreds to thousands of hidden reasoning tokens
    per call, which is by far the biggest cost for a task this small. The OpenAI-compatible endpoint
    has no reliable way to turn that off; the native API does (`think: false`).
    """
    url = str(client.base_url).rstrip("/")
    url = (url[:-3] if url.endswith("/v1") else url) + "/api/chat"
    body = {"model": model, "messages": messages, "format": schema, "stream": False,
            "think": False, "options": {"temperature": temperature}}
    for attempt in range(2):
        request = urllib.request.Request(url, data=json.dumps(body).encode(),
                                         headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=600) as response:
                return json.loads(json.loads(response.read())["message"]["content"])
        except urllib.error.HTTPError as ex:
            detail = ex.read().decode(errors="ignore")
            if attempt == 0 and "think" in detail.lower():  # model without thinking support
                body.pop("think")
                continue
            raise RuntimeError(f"Ollama error {ex.code}: {detail}") from ex


def structured_completion(client, model, system, user, response_model, temperature=0):
    """Ask the LLM for an instance of a Pydantic model.

    The server constrains decoding to the model's JSON schema, so enum/Literal fields can ONLY take
    allowed values. Uses Ollama's native API when talking to Ollama (so thinking can be disabled),
    OpenAI structured outputs otherwise, and JSON mode + validation as a last resort.
    """
    messages = [{"role": "system", "content": system}, {"role": "user", "content": user}]
    if _is_ollama(client):
        data = _ollama_structured(client, model, messages, response_model.model_json_schema(), temperature)
    else:
        try:
            response = client.chat.completions.parse(model=model, messages=messages,
                                                     response_format=response_model, temperature=temperature)
            if response.choices[0].message.parsed is not None:
                return response.choices[0].message.parsed
        except Exception as ex:  # older servers / models without json_schema support
            print(f"(structured outputs unavailable, falling back to JSON mode: {type(ex).__name__})")
        schema = json.dumps(response_model.model_json_schema())
        messages[0]["content"] += f"\n\nRespond ONLY with JSON matching this JSON schema:\n{schema}"
        response = client.chat.completions.create(model=model, messages=messages, temperature=temperature,
                                                  response_format={"type": "json_object"})
        data = json.loads(response.choices[0].message.content)
    for field in response_model.model_fields:  # small models sometimes omit nullable fields
        data.setdefault(field, None)
    return response_model.model_validate(data)


def run_cached(fn, inputs, cache, cache_file=None, workers=4, desc=None):
    """Run fn over inputs in parallel with a progress bar, skipping anything already in `cache`
    (a dict keyed by (fn name, input)). Failures are recorded as {} so one bad call can't sink a run.
    With cache_file, results are saved to disk so re-running the notebook costs nothing."""
    from concurrent.futures import ThreadPoolExecutor, as_completed
    try:
        from tqdm.auto import tqdm
    except ImportError:
        tqdm = lambda it, **kw: it
    name = fn.__name__
    todo = [x for x in dict.fromkeys(inputs) if (name, x) not in cache]
    if todo:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {pool.submit(fn, x): x for x in todo}
            for future in tqdm(as_completed(futures), total=len(futures), desc=desc or name):
                x = futures[future]
                try:
                    cache[(name, x)] = future.result()
                except Exception as ex:
                    print(f"{name}({x!r}) failed: {ex}")
                    cache[(name, x)] = {}
        if cache_file:
            save_llm_cache(cache, cache_file)
    return {x: cache[(name, x)] for x in inputs}


def load_llm_cache(cache_file):
    if not os.path.exists(cache_file):
        return {}
    with open(cache_file) as f:
        return {(row["fn"], row["input"]): row["output"] for row in json.load(f)}


def save_llm_cache(cache, cache_file):
    with open(cache_file, "w") as f:
        json.dump([{"fn": fn, "input": x, "output": out} for (fn, x), out in cache.items()], f, indent=1)
