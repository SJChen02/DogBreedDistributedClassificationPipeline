#!/usr/bin/env python3
"""
Resolve dataset URLs into the Ansible dataset-staging command.
Supports Kaggle, Google Drive, and direct HTTP links.
"""

import argparse
import re
import subprocess
import os

from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent
ANSIBLE_DIR = REPO_ROOT / "ansible"
PLAYBOOK    = ANSIBLE_DIR / "playbooks" / "03-dataset.yml"
INVENTORY   = ANSIBLE_DIR / "inventory.ini"
ANSIBLE_CFG = ANSIBLE_DIR / "ansible.cfg"

def resolve(url: str, kaggle_token: str = "") -> dict:
    """Return dict with download_url and auth_header for the given URL."""
    # Normalize supported dataset URLs into the variables 03-dataset.yml expects.

    # Kaggle dataset page URL.
    kaggle_page = re.match(
        r"https?://www\.kaggle\.com/datasets/([^/]+/[^/?#]+)", url
    )
    if kaggle_page:
        slug = kaggle_page.group(1)
        return {
            "download_url": f"https://www.kaggle.com/api/v1/datasets/download/{slug}",
            "auth_header": f"Authorization: Bearer {kaggle_token}",
            "filename": slug.replace("/", "_"),
        }

    # Kaggle API URL.
    kaggle_api = re.match(
        r"https?://www\.kaggle\.com/api/v1/datasets/download/([^/?#]+/[^/?#]+)", url
    )
    if kaggle_api:
        slug = kaggle_api.group(1)
        return {
            "download_url": url,
            "auth_header": f"Authorization: Bearer {kaggle_token}",
            "filename": slug.replace("/", "_"),
        }

    # Google Drive share link.
    gdrive_share = re.match(
        r"https?://drive\.google\.com/file/d/([^/]+)", url
    )
    if gdrive_share:
        file_id = gdrive_share.group(1)
        return {
            "download_url": f"https://drive.google.com/uc?export=download&id={file_id}",
            "auth_header": "",
            "filename": file_id,
        }

    # Google Drive direct link.
    gdrive_uc = re.match(r"https?://drive\.google\.com/uc", url)
    if gdrive_uc:
        return {
            "download_url": url,
            "auth_header": "",
            "filename": "gdrive_dataset",
        }

    # Direct HTTP/HTTPS link.
    return {
        "download_url": url,
        "auth_header": "",
        "filename": url.rstrip("/").split("/")[-1].split("?")[0] or "dataset",
    }


def main():
    # Resolve one input URL and optionally run the dataset playbook immediately.
    parser = argparse.ArgumentParser(description="Resolve dataset URL for Ansible")
    parser.add_argument("--url", required=True, help="Dataset URL")
    parser.add_argument("--kaggle-token", default="", help="Kaggle API token (for Kaggle URLs)")
    parser.add_argument("--run", action="store_true", help="Run ansible-playbook directly")
    args = parser.parse_args()

    result = resolve(args.url, args.kaggle_token)

    # Build the ansible-playbook command with the resolved download variables.
    cmd = [
        "ansible-playbook",
        "-i", str(INVENTORY),
        str(PLAYBOOK),
        "-e", f"download_url={result['download_url']}",
        "-e", f"auth_header={result['auth_header']}",
        "-e", f"dataset_filename={result['filename']}",
    ]

    if args.run:
        # Execute the dataset playbook now using the repo-local ansible.cfg.
        print(f"[url_resolver] Running: {' '.join(cmd)}")
        env = {**os.environ, "ANSIBLE_CONFIG": str(ANSIBLE_CFG)}
        subprocess.run(cmd, cwd=str(ANSIBLE_DIR), env=env, check=True)
    else:
        # Print the resolved command so it can be copied into a shell manually.
        print(" \\\n  ".join(cmd))

if __name__ == "__main__":
    main()
