import os
import sys
import glob

cwd = os.path.dirname(os.path.dirname(__file__))
files = []

if '--server' in sys.argv:
    files.append('server/Cargo.toml')
    files += glob.glob('server/src/**/*.rs', recursive=True)

if '--client' in sys.argv:
    files += glob.glob('client/src-tauri/**/*.rs', recursive=True)
    files.append('client/src-tauri/capabilities/default.json')
    files.append('client/src-tauri/Cargo.toml')
    files.append('client/src-tauri/tauri.conf.json')
    files.append('client/src/index.html')
    files.append('client/src/css/app.css')
    files.append('client/src/css/base.css')
    files.append('client/src/css/login.css')
    files.append('client/src/js/actions.js')
    files.append('client/src/js/api.js')
    files.append('client/src/js/audio.js')
    files.append('client/src/js/dialog.js')
    files.append('client/src/js/encryption.js')
    files.append('client/src/js/events.js')
    files.append('client/src/js/main.js')
    files.append('client/src/js/state.js')
    files.append('client/src/js/theme.js')
    files.append('client/src/js/ui.js')
    files.append('client/src/js/utils.js')

out = open('joined.txt', 'w', encoding='utf-8')
ret = ''

for fn in files:
    ret += 'FILE: ' + fn + '\n'
    # for line in open(os.path.join(cwd, fn), encoding='utf-8').read().split('\n'):
    #     ret += line.strip() + '\n'
    ret += open(os.path.join(cwd, fn), encoding='utf-8').read() + '\n'

out.write(ret)
