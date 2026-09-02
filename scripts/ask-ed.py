#!/usr/bin/env python3
"""Ask Elastio's encryption detector about what quell-classify gathered.

THIS STANDS IN FOR ELASTIO'S OWN CLIENT. Quell writes files and a manifest
because ED's interface is a file path; who asks ED, and how, is Elastio's
side of the seam. This script exists so the demo can show the whole chain on
one machine, and it is the only piece of the chain that is not Quell's.

Reads a manifest written by quell-classify, asks ED about each file, and
writes the verdicts as JSON for `quell -encryption` to read.

    cd $QUELL_ED_REPO && uv run python ask-ed.py <manifest.json> > verdicts.json

It must run under ED's own interpreter -- its engine needs a newer Python than
a system one is likely to be -- which is why the demo invokes it through `uv
run` from the detector's checkout. Point QUELL_ED_REPO at that checkout. Exits
non-zero if the detector cannot be reached, so a caller can skip the step
rather than pretend it ran.
"""
import json
import os
import sys


def main() -> int:
    if len(sys.argv) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    manifest_path = sys.argv[1]

    repo = os.environ.get("QUELL_ED_REPO", os.path.expanduser("~/personal/greg/ed"))
    sys.path.insert(0, repo)
    try:
        from cryptalball.classifier import classify_file
        from cryptalball.data_types import AlgorithmParameters, ExtractionPass
        from cryptalball.feature_extractor import extract_features
        from cryptalball.file_source import LocalFileSource
    except ImportError as e:
        print(f"ask-ed: no encryption detector at {repo}: {e}", file=sys.stderr)
        print("        set QUELL_ED_REPO, or install its dependencies", file=sys.stderr)
        return 1

    from dataclasses import replace

    # cs_threshold is the smallest input ED will judge. Its default is 8 KB;
    # 2 KB is the measured floor at which encrypted and ordinary content still
    # separate cleanly, and quell-classify will not send less than that.
    params = replace(AlgorithmParameters.defaults(), cs_threshold=2048)

    with open(manifest_path) as fh:
        blobs = json.load(fh)

    out = []
    for b in blobs:
        features = extract_features(LocalFileSource(b["file"], None), params, ExtractionPass.FIRST)
        result = classify_file(features, params)
        out.append({
            "relation": b["relation"],
            "column": b["column"],
            "rows": b["rows"],
            "sampled": b["sampled"],
            "classification": result.classification.name,
            "normalised_entropy": round(features.norm_entropy or 0.0, 2),
        })
    json.dump(out, sys.stdout, indent=2)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
