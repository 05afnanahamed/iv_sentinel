import argparse
import csv
import sys
from collections import Counter

import numpy as np
from sklearn.metrics import confusion_matrix
from sklearn.model_selection import LeaveOneGroupOut
from sklearn.tree import DecisionTreeClassifier, _tree

FEATURES = [
    "voc_mv", "imax_ma", "pmax_mw", "ff", "rs_ohm",
    "ref_r", "ldr_r", "tp_c", "ta_c", "rh", "mis_pct",
]

REQUIRED_COLS = ["class", "run_id", "session"] + FEATURES


def load_csv(path):
    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        missing = [c for c in REQUIRED_COLS if c not in (reader.fieldnames or [])]
        if missing:
            raise ValueError(f"Missing columns: {missing}")
        rows = list(reader)
    if not rows:
        raise ValueError("CSV is empty")

    X = np.array([[float(r[c]) for c in FEATURES] for r in rows], dtype=float)
    y = np.array([r["class"].strip() for r in rows], dtype=object)
    runs = np.array([r["run_id"].strip() for r in rows], dtype=object)
    sessions = np.array([r["session"].strip() for r in rows], dtype=object)
    return X, y, runs, sessions


def warn_coverage(y, runs, sessions):
    run_counts = Counter()
    seen_runs = set()
    for cls, rid in zip(y, runs):
        key = (cls, rid)
        if key not in seen_runs:
            seen_runs.add(key)
            run_counts[cls] += 1
    for cls in sorted(set(y)):
        if run_counts[cls] < 5:
            print(f"WARNING: class '{cls}' has only {run_counts[cls]} unique run_id (<5).", file=sys.stderr)
    uniq_sess = set(sessions)
    if len(uniq_sess) <= 1:
        print(f"WARNING: only {len(uniq_sess)} session found; leave-one-session-out CV cannot generalize.", file=sys.stderr)


def naive_loss_rule_pred(X, y):
    # Naive baseline: if power loss >= 20% vs baseline max, predict SOILING_SUSPECTED else HEALTHY
    p_idx = FEATURES.index("pmax_mw")
    ref_idx = FEATURES.index("ref_r")
    healthy_mask = y == "HEALTHY"
    p_base = float(np.median(X[healthy_mask, p_idx])) if np.any(healthy_mask) else float(np.max(X[:, p_idx]))
    p_base = max(p_base, 1.0)
    preds = []
    for row in X:
        ref = max(float(row[ref_idx]), 0.05)
        loss_pct = (1.0 - float(row[p_idx]) / (p_base * ref)) * 100.0
        preds.append("SOILING_SUSPECTED" if loss_pct >= 20.0 else "HEALTHY")
    return np.array(preds, dtype=object)


def export_c_tree(clf, classes, fn_name="predict_tree_c"):
    t = clf.tree_
    feat = t.feature
    thr = t.threshold
    val = t.value

    lines = [
        "typedef struct { const char *label; float conf; } iv_tree_out_t;",
        "",
        f"iv_tree_out_t {fn_name}(const float f[{len(FEATURES)}]) {{",
        "    /* features: " + ", ".join(f"{i}={n}" for i, n in enumerate(FEATURES)) + " */",
    ]

    def emit(node, depth):
        pad = "    " * (depth + 1)
        if feat[node] != _tree.TREE_UNDEFINED:
            name = FEATURES[feat[node]]
            lines.append(f"{pad}if (f[{feat[node]}] <= {thr[node]:.6f}f) {{ /* {name} */")
            emit(t.children_left[node], depth + 1)
            lines.append(f"{pad}}} else {{")
            emit(t.children_right[node], depth + 1)
            lines.append(f"{pad}}}")
        else:
            counts = val[node][0]
            total = float(np.sum(counts))
            best_i = int(np.argmax(counts))
            purity = float(counts[best_i] / total) if total > 0 else 0.0
            label = str(classes[best_i])
            if purity < 0.70:
                lines.append(f'{pad}return (iv_tree_out_t){{"UNCERTAIN", {purity:.4f}f}};')
            else:
                lines.append(f'{pad}return (iv_tree_out_t){{"{label}", {purity:.4f}f}};')

    emit(0, 0)
    lines.append("}")
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("csv_path", help="Dataset CSV with class,run_id,session,<features>")
    args = ap.parse_args()

    X, y, runs, sessions = load_csv(args.csv_path)
    warn_coverage(y, runs, sessions)

    classes = sorted(list(set(y)))
    logo = LeaveOneGroupOut()
    n_splits = logo.get_n_splits(groups=sessions)

    oof_pred = np.empty_like(y)
    oof_conf = np.zeros(len(y), dtype=float)

    if n_splits >= 2:
        for tr, te in logo.split(X, y, groups=sessions):
            clf = DecisionTreeClassifier(max_depth=3, random_state=42)
            clf.fit(X[tr], y[tr])
            probs = clf.predict_proba(X[te])
            idx = np.argmax(probs, axis=1)
            conf = probs[np.arange(len(te)), idx]
            pred = np.where(conf < 0.70, "UNCERTAIN", clf.classes_[idx])
            oof_pred[te] = pred
            oof_conf[te] = conf
    else:
        clf = DecisionTreeClassifier(max_depth=3, random_state=42)
        clf.fit(X, y)
        probs = clf.predict_proba(X)
        idx = np.argmax(probs, axis=1)
        oof_conf = probs[np.arange(len(X)), idx]
        oof_pred = np.where(oof_conf < 0.70, "UNCERTAIN", clf.classes_[idx])

    labels = sorted(list(set(y) | set(oof_pred)))
    cm = confusion_matrix(y, oof_pred, labels=labels)
    print("=== Leave-One-Session-Out CV Confusion Matrix (rows=true, cols=pred) ===")
    print("Labels:", labels)
    print(cm)

    print("\n=== Per-Class Recall (LOSO) ===")
    for i, c in enumerate(labels):
        row_sum = int(np.sum(cm[i]))
        rec = (cm[i, i] / row_sum * 100.0) if row_sum else 0.0
        print(f"  {c:22s}: {rec:6.1f}% ({cm[i, i]}/{row_sum})")

    naive_pred = naive_loss_rule_pred(X, y)
    non_soil = y != "SOILING_SUSPECTED"
    naive_false_clean = int(np.sum((naive_pred == "SOILING_SUSPECTED") & non_soil))
    tree_false_clean = int(np.sum((oof_pred == "SOILING_SUSPECTED") & non_soil))
    avoided = max(0, naive_false_clean - tree_false_clean)
    print("\n=== Ablation vs Naive (loss >= 20% => clean) ===")
    print(f"  Naive false-clean dispatches : {naive_false_clean}")
    print(f"  Tree  false-clean dispatches : {tree_false_clean}")
    print(f"  Avoided false-clean dispatches: {avoided}")

    final_clf = DecisionTreeClassifier(max_depth=3, random_state=42)
    final_clf.fit(X, y)
    print("\n=== Pure-C Depth-3 Decision Tree ===")
    print(export_c_tree(final_clf, final_clf.classes_))


if __name__ == "__main__":
    main()