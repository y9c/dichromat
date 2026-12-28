"""Pin a single published SIF and data archive for the entire job matrix."""

import json
import os
import re
import subprocess

repo = os.environ["GITHUB_REPOSITORY"]
releases = json.loads(
    subprocess.check_output(
        ["gh", "api", "--paginate", "--slurp", f"repos/{repo}/releases?per_page=100"]
    )
)
available = {
    r["tag_name"]: r
    for page in releases
    for r in page
    if not r["draft"] and not r["prerelease"]
}


def select(pattern, suffix, prefix):
    versions = {
        tuple(map(int, m.groups())): tag
        for tag in available
        if (m := re.fullmatch(pattern, tag))
    }
    tag = versions[max(versions)]
    (asset,) = [a for a in available[tag]["assets"] if a["name"] == suffix.format(tag)]
    digest = asset["digest"].removeprefix("sha256:")
    if not re.fullmatch("[0-9a-f]{64}", digest):
        raise ValueError(tag)
    print(f"{prefix}_tag={tag}")
    print(
        f"{prefix}_url=https://github.com/{repo}/releases/download/{tag}/{asset['name']}"
    )
    print(f"{prefix}_sha={digest}")


select(r"v(\d+)\.(\d+)\.(\d+)", "litmus.sif", "sif")
select(r"data-v(\d+)", "litmus-{}.tar.xz", "data")
