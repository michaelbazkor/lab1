"""Writes the Q2 cells of notebook.ipynb from q2_pipeline.py and q2_diagnostics.py.

Only cells tagged metadata.q2_generated are replaced, so Question 1 work in the same notebook
is left alone. Creates notebook.ipynb from the template the first time.
Run: python build_q2_cells.py
"""
import json, os, re, uuid
HERE = os.path.dirname(os.path.abspath(__file__))
NB, TEMPLATE = os.path.join(HERE, "notebook.ipynb"), os.path.join(HERE, "HW2 Submission Template.ipynb")

def split_cells(path):
    """Split a '# %% title' file into (title, code) cells; the file header is dropped."""
    parts = re.split(r"^# %%[ \t]*(.*)$", open(path, encoding="utf-8").read(), flags=re.M)
    return [(parts[i].strip(), parts[i + 1].strip("\n")) for i in range(1, len(parts), 2)]

def code(src):
    return {"cell_type": "code", "execution_count": None, "id": uuid.uuid4().hex[:8],
            "metadata": {"q2_generated": True}, "outputs": [], "source": src.splitlines(keepends=True)}

def md(src):
    return {"cell_type": "markdown", "id": uuid.uuid4().hex[:8],
            "metadata": {"q2_generated": True}, "source": src.splitlines(keepends=True)}

MATCH = '''def match(listings_df):
    """Return one row per listing in listings_df: property_id, hotel_id ('' = no match)."""
    return (match_details(listings_df)
            .select("property_id",
                    F.when(F.col("accept"), F.col("best_hotel_id")).otherwise(F.lit("")).alias("hotel_id")))'''

nb = json.load(open(NB if os.path.exists(NB) else TEMPLATE, encoding="utf-8"))
cells = nb["cells"]
src = lambda c: "".join(c["source"])
# drop previously generated cells and the template's placeholder pipeline/match cells
cells = [c for c in cells if not c.get("metadata", {}).get("q2_generated")
         and not src(c).startswith("# Your pipeline code")
         and not (src(c).startswith("def match(listings_df):") and "NotImplementedError" in src(c))]
anchor = next(i for i, c in enumerate(cells) if src(c).startswith("# Load the Question 2 files"))
new = [md("### Q2 pipeline\nNormalise both sides, generate candidates by location, score each pair, decide.")]
for title, body in split_cells(os.path.join(HERE, "q2_pipeline.py")):
    new.append(code(f"# {title}\n{body}"))
new.append(code(MATCH))
new.append(md("### Q2 diagnostics\nCandidate generation, why listings were (not) matched, sensitivity "
              "to the threshold and margin, the score distribution, and the least-sure decisions."))
for title, body in split_cells(os.path.join(HERE, "q2_diagnostics.py")):
    new.append(code(f"# {title}\n{body}"))
nb["cells"] = cells[:anchor + 1] + new + cells[anchor + 1:]
json.dump(nb, open(NB, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
print(f"wrote notebook.ipynb: {len(nb['cells'])} cells ({len(new)} generated)")
for c in nb["cells"]:
    print("  ", ("[gen] " if c["metadata"].get("q2_generated") else "      ") + c["cell_type"][:4], src(c).splitlines()[0][:80] if c["source"] else "")
