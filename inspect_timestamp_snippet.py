import pathlib
p = pathlib.Path('js/2103f368d28ab59e.js')
t = p.read_text(encoding='utf-8', errors='replace')
sub = 'new Date(c[t].timestamp).toLocaleTimeString("en-US"'
i = t.find(sub)
print('pos', i)
if i >= 0:
    start = max(0, i-300)
    end = min(len(t), i+300)
    print(t[start:end])
else:
    print('NOT FOUND')
