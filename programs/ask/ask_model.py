"""Gives one star to an AI model of your choice.

python ask/ask_model.py star STAR_FOLDER RUN_FOLDER [--command "..."]
    Prepares RUN_FOLDER: input/ with a copy of the star file, an empty work/ and prompt.txt with our task.
python ask/ask_model.py read REPORT.md RUN_FOLDER [--command "..."]
    Prepares prompt.txt that asks a model to copy the facts of a finished report into a form.

Without --command nothing is sent anywhere. Open prompt.txt and hand it over yourself. With --command the program runs
your own command line client inside RUN_FOLDER, gives it prompt.txt as input and keeps what it prints: report.md for a
star, answer.json for a report. The model needs a tool to run programs for the first task. Such a tool can change files
and use the network, so run it in a container or on a computer without private data. A run can cost money.
"""
import argparse, json, re, shutil, subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
FILES = ("kopf.txt", "werte.txt", "lesen.py")

def star(folder, run):
    """The prompt as we used it: instructions, task, rules, and one more paragraph when infrared data are there."""
    for name in FILES:
        if not (folder / name).is_file():
            raise SystemExit(f"{folder} holds no {name}")
    (run / "work").mkdir(parents=True)
    (run / "input").mkdir()
    more = [n for n in ("infrarot.txt",) if (folder / n).is_file()]
    for name in (*FILES, *more):
        shutil.copyfile(folder / name, run / "input" / name)
    parts = [(HERE / n).read_text(encoding="utf-8") for n in ("instructions.txt", "task.txt", "rules.txt", *(["infrared.txt"] if more else []))]
    return parts[0] + "\n" + "".join(parts[1:]), "report.md"

def read(report, run):
    run.mkdir(parents=True)
    rules = (HERE.parent / "reading/read_report_prompt.txt").read_text(encoding="utf-8")
    return f"{rules}\nSTAR {report.stem}\nREPORT\n{report.read_text(encoding='utf-8')}\nEND OF REPORT {report.stem}\n", "answer.json"

def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("what", choices=("star", "read")), a.add_argument("source", type=Path), a.add_argument("run", type=Path)
    a.add_argument("--command")
    a = a.parse_args()
    if a.run.exists():
        raise SystemExit(f"{a.run} exists already. Every run gets a new folder, so that nothing is overwritten.")
    prompt, name = (star if a.what == "star" else read)(a.source, a.run)
    (a.run / "prompt.txt").write_text(prompt, encoding="utf-8", newline="\n")
    if not a.command:
        print(f"Ready: {a.run / 'prompt.txt'}. Nothing was sent. Start your model in the folder {a.run} and give it this text.")
        return
    r = subprocess.run(a.command, shell=True, cwd=a.run, input=prompt.encode(), stdout=subprocess.PIPE)
    text = r.stdout.decode("utf-8", "replace")
    if r.returncode or not text.strip():
        raise SystemExit(f"The command ended with code {r.returncode} and {len(text)} characters. Nothing was stored.")
    if a.what == "read":      # some models put a frame around the JSON object
        text = json.dumps(json.loads(re.sub(r"^\s*```\w*|```\s*$", "", text)), indent=1, ensure_ascii=False) + "\n"
    (a.run / name).write_text(text, encoding="utf-8", newline="\n")
    print("Stored:", a.run / name)

if __name__ == "__main__":
    main()
