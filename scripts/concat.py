import os
import sys
import glob

cwd = os.path.dirname(os.path.dirname(__file__))
files = []

if '--server' in sys.argv:
    files.append('server/Cargo.toml')
    files += glob.glob('server/src/*.rs', recursive=False)

if '--client' in sys.argv:
    files += glob.glob('client/src-tauri/**/*.rs', recursive=True)
    files += glob.glob('client/src/css/*.css', recursive=False)
    files += glob.glob('client/src/js/*.js', recursive=False)
    files.append('client/src-tauri/capabilities/default.json')
    files.append('client/src-tauri/Cargo.toml')
    files.append('client/src-tauri/tauri.conf.json')
    files.append('client/src/index.html')

out = open('joined.txt', 'w', encoding='utf-8')
ret = ''

for fn in files:
    ret += 'FILE: ' + fn + '\n'
    # for line in open(os.path.join(cwd, fn), encoding='utf-8').read().split('\n'):
    #     ret += line.strip() + '\n'
    ret += open(os.path.join(cwd, fn), encoding='utf-8').read() + '\n'

out.write(ret)
