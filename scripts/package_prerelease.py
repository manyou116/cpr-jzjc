"""Build CPR prerelease variants with the official CLI and the same binary as stable."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
LINES = ('3.66.0', '3.66.1', '3.67.0')


def requirement(line):
    # Rust semver accepts prereleases only for an explicitly named major.minor.patch.
    if not re.fullmatch(r'(?:0|[1-9][0-9]*)(?:\.(?:0|[1-9][0-9]*)){2}', line):
        raise ValueError('Expected a numeric CPR line, e.g. 3.66.1')
    if tuple(map(int, line.split('.'))) <= (3, 54, 0):
        raise ValueError('Prerelease is below the stable minimum 3.54.0')
    return f'>={line}-0'


def build(args, line):
    manifest = json.loads((ROOT/'plugin.json').read_text())
    manifest['engines']['codex-proxy-rs'] = requirement(line)
    out = Path(args.output).resolve()
    out.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as scratch:
        work = Path(scratch)
        (work/'plugin.json').write_text(json.dumps(manifest, ensure_ascii=False))
        for prefix, src in [('web', ROOT/'frontend/dist'), ('legal', ROOT/'legal')]:
            shutil.copytree(src, work/prefix)
        subprocess.run(['cpr-plugin', 'package', '--manifest', 'plugin.json', '--binary',
                        str(Path(args.binary).resolve(strict=True)), '--target', args.target,
                        '--output-dir', 'out'], cwd=work, check=True)
        archive, = (work/'out').glob('*.tar.gz')
        dest = out / archive.name.replace('.tar.gz', f'-cpr-{line}-pre.tar.gz')
        shutil.copyfile(archive, dest)
        digest = hashlib.sha256(dest.read_bytes()).hexdigest()
        dest.with_name(dest.name+'.sha256').write_text(f'{digest}  {dest.name}\n')
        print(dest)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True)
    parser.add_argument('--target', required=True)
    parser.add_argument('--output', default='dist')
    parser.add_argument('--line', action='append', help='CPR numeric base, e.g. 3.66.1')
    options = parser.parse_args()
    for version in options.line or LINES:
        build(options, version)
