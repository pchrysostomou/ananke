"""Random manifests with odd characters: is what gh gets what the manifest holds?  fuzz.py SCRIPT BIN N"""
import base64, gzip, json, os, pathlib, random, subprocess, sys, tempfile
script, bin_, n = sys.argv[1], sys.argv[2], int(sys.argv[3])
r = random.Random(20261223)
bits = ["\\", "\\\\", "\\n", "'", '"', "$", "$(id)", "`id`", "${x}", "%s", "%", "*", "?", "[a]", "~", "!", "#", "&", ";", "|", "<", ">", "\t", "\u0001", "\u0007", "\u007f", "\u0080", "é", "λ", "Ω", "\u2028", "\ufeff", "😀", " ", "  ", "a", "b", "-", "--", "=", "x=1", "\u001b[31m", "\\u0041", "\\0", "/", "//", ",", "{", "}", "[", "]", ":"]
def text(k=None): return "".join(r.choice(bits) for _ in range(k or r.randint(1, 12)))
bad = 0
for i in range(n):
    with tempfile.TemporaryDirectory(prefix="fuzz-") as at:
        at = pathlib.Path(at)
        t = "-p a " + text()
        name = {text() + str(j) for j in range(3)}
        a, b, c = sorted(name)[:3]
        patch = os.urandom(r.randint(1, 400)).replace(b"\n", b"") + b"\n"
        (at / "p.patch").write_bytes(patch)
        cases = [{"name": a, "expect": "pass", "test": t}, {"name": b, "expect": "fail", "test": t, "says": [text(), text()], "fails": [text()], "patch": "p.patch"}, {"name": c, "expect": "pass", "test": text(), "seeds": r.choice([1, 20, "1000", "7"])}]
        m = {"title": text(), "cases": cases}
        if r.random() < .5: m["base"] = "p.patch"
        body = json.dumps(m, ensure_ascii=r.random() < .5, indent=r.choice([None, 1]))
        (at / "m.json").write_text(body)
        lang = r.choice(["C", "en_US.UTF-8", "C.UTF-8", ""])
        env = {"PATH": f"{bin_}:{os.environ['PATH']}", "HOME": "/nobody/at/all", "SENT": str(at / "sent"), "LANG": lang, "TMPDIR": str(at)}
        how = r.choice(["file", "pipe"])
        arg = [script, str(at / "m.json"), "branch"] if how == "file" else None
        if how == "pipe":
            # patches lie beside the manifest, so a pipe can carry only cases without one
            m = {"title": m["title"], "cases": [cases[0], cases[2]]}
            (at / "m.json").write_text(json.dumps(m, ensure_ascii=False))
            arg = ["bash", "-c", '"$0" <(cat "$1") branch', script, str(at / "m.json")]
        d = subprocess.run(arg, env=env, capture_output=True, stdin=subprocess.DEVNULL)
        if not (at / "sent").exists():
            bad += 1; print("NOT SENT", lang, how, d.returncode, d.stderr[-300:], json.dumps(m)[:300]); continue
        sent = (at / "sent").read_bytes().split(b"\0")[:-1]
        f = dict(x.split(b"=", 1) for x in sent if b"=" in x and x.split(b"=", 1)[0] in (b"title", b"base", b"cases"))
        got = json.loads(f[b"cases"])
        for g in got:
            if "patch" in g:
                assert gzip.decompress(base64.b64decode(g["patch"])) == patch; g["patch"] = "p.patch"
        ok = f[b"title"].decode() == m["title"] and got == m["cases"] and (("base" not in m and f[b"base"] == b"") or ("base" in m and gzip.decompress(base64.b64decode(f[b"base"])) == patch))
        if not ok:
            bad += 1; print("DIFFERENT", repr(lang), how, "\n  title", ascii(f[b"title"].decode(errors='replace')), ascii(m["title"]), "\n  cases", ascii(got)[:600], "\n       ", ascii(m["cases"])[:600])
print(n, "manifests,", bad, "not sent as they are")
