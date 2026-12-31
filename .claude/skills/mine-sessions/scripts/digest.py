#!/usr/bin/env python3
"""Turn your own Claude Code session logs into short files that can be read and quoted.

  digest.py                                       list the projects that have logs, write nothing
  digest.py --match my-app                        digest every session of the projects that match
  digest.py --match my-app old-name --since 2026-01-01 --until 2026-01-31
  digest.py --match my-app --history --scan-secrets --out ~/mining/my-app

Each session becomes up to three files:
  .user.md     what the user sent: typed messages, slash commands, accepted suggestions
  .dialog.md   the same, plus Claude's text, its option questions and its briefs to subagents
  .answers.md  answers to option questions, and messages typed while Claude was working
INDEX.md holds the index that is also printed. All times are UTC, as in the logs.

It reads the Claude Code folder (~/.claude, or CLAUDE_CONFIG_DIR) and changes nothing in it. Without
--out it writes to a new folder under ~/session-mining, and stops if that is in a git repository.
A run replaces files of the same name and deletes none, so use a new folder for other options.
"""
import argparse
import datetime
import json
import os
import re
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from pathlib import Path

# Longest text kept, in characters. What the user wrote is never trimmed. Pastes in the history are.
CLAUDE_LIMIT, BRIEF_LIMIT, QUESTION_LIMIT, PASTE_LIMIT = 6000, 5000, 3000, 3000

# kind of entry: (heading in the files, files that hold it)
KINDS = {
    "typed": ("USER", ("user", "dialog")),
    "command": ("USER-COMMAND", ("user", "dialog")),
    "suggestion": ("USER-ACCEPTED-A-SUGGESTION", ("user", "dialog")),
    "program": ("SENT-BY-A-PROGRAM", ("dialog",)),
    "interrupt": ("USER-INTERRUPTED", ("dialog",)),
    "claude": ("CLAUDE", ("dialog",)),
    "question": ("CLAUDE-ASKS", ("dialog",)),
    "brief": ("CLAUDE-DELEGATES", ("dialog",)),
    "answer": ("ANSWER", ("answers",)),
    "midwork": ("TYPED-WHILE-CLAUDE-WORKED", ("answers",)),
}

# User records that the machine wrote. Newer logs name the origin; these prefixes cover older ones.
NOISE = (
    "<task-notification", "<agent-message", "<teammate-message", "Another Claude session sent",
    "<local-command", "<bash-stdout", "<bash-stderr", "Caveat: The messages below",
    "This session is being continued from a previous conversation", "<artifact-content-authored",
)

# Known token shapes, a name such as "token" next to a long value, and long runs of mixed letters and digits.
SECRET = re.compile(r"""
    -----BEGIN\ [A-Z ]*PRIVATE\ KEY
  | \b[spr]k[-_][A-Za-z0-9_-]{20,}
  | \bgh[pousr]_[A-Za-z0-9]{30,} | \bgithub_pat_\w{30,} | \bgl(?:pat|sa|c)[-_][\w-]{20,}
  | \bxox[a-z]-[\w-]{10,} | \bxapp-[\w-]{10,}
  | \b(?:AKIA|ASIA)[A-Z0-9]{16}\b | \bAIza[\w-]{35} | \bya29\.[\w-]{20,}
  | \bnpm_[A-Za-z0-9]{36} | \bpypi-[\w-]{40,} | \bhf_[A-Za-z0-9]{30,} | \bdop_v1_\w{40,}
  | \bSG\.[\w-]{16,}\.[\w-]{16,} | \bcf[a-z]{1,3}_[A-Za-z0-9_-]{30,}
  | \beyJ[\w-]{10,}\.[\w-]{10,}\.[\w-]{5,}
  | \b[Bb]earer\s+(?=[^\s"']*\d)[\w.~+/=-]{20,}
  | ://[^\s/:@"'<>]+:[^\s/@"'<>]{8,}@
  | (?i:key|token|secret|passw(?:or)?d|credentials?)["'`]?\s*(?:[:=]|\bis\b)\s*["'`]?
    (?=[\w+/.~=-]*\d)(?=[\w+/.~=-]*[A-Za-z])[\w+/.~=-]{20,}
  | (?<![A-Za-z0-9])(?=[A-Za-z0-9]*[a-z])(?=[A-Za-z0-9]*[A-Z])(?=(?:[A-Za-z]*\d){3})[A-Za-z0-9]{24,}
""", re.VERBOSE)


@dataclass
class Entry:
    kind: str
    at: str  # UTC, to the minute
    text: str
    uid: str  # the same in a forked session's copy of this entry


@dataclass
class Session:
    path: Path
    entries: list = field(default_factory=list)
    folders: list = field(default_factory=list)
    branches: list = field(default_factory=list)
    copied_from: Counter = field(default_factory=Counter)

    @property
    def id(self):
        return self.path.stem

    def count(self, kind):
        return sum(e.kind == kind for e in self.entries)


def claude_home():
    return Path(os.environ.get("CLAUDE_CONFIG_DIR") or Path.home() / ".claude")


def dashed(path):
    """The way Claude Code turns a working folder into a project folder name."""
    return re.sub(r"[^A-Za-z0-9]", "-", path)


def matches(needles, *paths):
    hay = [p.lower() for path in paths for p in (path, dashed(path))]
    return any(n.lower() in h for n in needles for h in hay)


def in_range(at, since, until):
    return (not since or at[:10] >= since) and (not until or (at and at[:10] <= until))


def save(path, text):
    path.write_text(text, encoding="utf-8", errors="replace")


def clip(text, limit):
    if len(text) <= limit:
        return text
    return f"{text[:limit]}\n[trimmed here, {len(text)} characters in the log]"


def plain_text(content):
    if isinstance(content, str):
        return content
    parts = []
    for block in content if isinstance(content, list) else []:
        if isinstance(block, dict) and block.get("type") == "text":
            parts.append(block.get("text") or "")
        elif isinstance(block, dict) and block.get("type") == "image":
            parts.append("[image]")
    return "\n".join(parts)


# Reading one session


def user_entry(rec, content):
    """(kind, text) for a user record, or None when the machine wrote it."""
    origin = rec.get("origin")
    origin = origin.get("kind") if isinstance(origin, dict) else None
    text = re.sub(r"<system-reminder>.*?</system-reminder>", "", plain_text(content), flags=re.S).strip()
    if not text or rec.get("isMeta") or rec.get("isCompactSummary") or origin not in (None, "human"):
        return None
    if text.startswith("[Request interrupted"):
        return "interrupt", text
    if origin is None and text.startswith(NOISE):
        return None
    kind = "typed"
    if name := re.search(r"^\s*(?:<command-message>.*?</command-message>\s*)?<command-name>(.*?)</command-name>", text, re.S):
        args = re.search(r"<command-args>(.*?)</command-args>", text, re.S)
        kind, text = "command", f"{name[1]} {args[1] if args else ''}".strip()
    elif shell := re.match(r"<bash-input>(.*?)</bash-input>", text, re.S):
        kind, text = "command", f"! {shell[1]}"
    if str(rec.get("entrypoint", "")).startswith("sdk"):
        kind = "program"
    elif rec.get("promptSource") == "suggestion_accepted":
        kind = "suggestion"
    return kind, text


def questions_text(tool_input):
    """An option question, or a plan put up for approval, as Claude showed it."""
    if "questions" not in tool_input:
        return "Plan for approval:\n" + str(tool_input.get("plan", ""))
    lines = []
    for q in tool_input["questions"]:
        lines.append(f"- Q: {q.get('question')}")
        lines += [f"  - {o.get('label')}: {o.get('description', '')}" for o in q.get("options", [])]
    return "\n".join(lines)


def how_answered(answer, labels):
    """Whether the user picked options or wrote something else. Picked options are joined by commas."""
    rest = answer
    for label in sorted(labels, key=len, reverse=True):
        rest = rest.replace(label, "")
    if rest.strip(" ,"):
        return "own words"
    return "picked the recommended option" if "(recommended)" in answer.lower() else "picked"


def answer_text(tool, tool_input, rec, block):
    """What the user replied to a question, or None for the result of any other tool."""
    raw = plain_text(block.get("content"))
    refused = raw.startswith(("The user doesn't want", "Error: The user doesn't want"))
    words = raw.split("the user said:", 1)[1].strip() if refused and "the user said:" in raw else ""
    if tool not in ("AskUserQuestion", "ExitPlanMode"):
        return f"REFUSED {tool}: {words}" if words else None
    asked = tool_input.get("questions")
    if refused or not asked:
        return f"{clip(questions_text(tool_input), QUESTION_LIMIT)}\n{'DECLINED TO ANSWER' if refused else 'REPLY'}: {words or raw[:200]}"
    result = rec.get("toolUseResult")
    if not isinstance(result, dict) or not isinstance(result.get("answers"), dict):
        return f"{clip(questions_text(tool_input), QUESTION_LIMIT)}\nANSWER: {raw}"
    lines = []
    for q in asked:
        labels = [str(o.get("label")) for o in q.get("options", [])]
        lines += [f"- Q: {clip(str(q.get('question')), QUESTION_LIMIT)}", f"  options: {' | '.join(labels)}"]
        reply = result["answers"].get(q.get("question"))
        lines.append(f"  ANSWER ({how_answered(str(reply), labels)}): {reply}" if reply else "  SKIPPED")
        notes = ((result.get("annotations") or {}).get(q.get("question")) or {}).get("notes")
        lines += [f"  NOTE: {notes}"] if notes else []
    return "\n".join(lines)


def record_entries(rec, asked):
    """Yield (kind, text) for one log record. `asked` maps a tool call to its name, input and time."""
    message = rec.get("message")
    content = message.get("content") if isinstance(message, dict) else None
    blocks = [b for b in content if isinstance(b, dict)] if isinstance(content, list) else []
    if rec.get("type") == "user":
        if entry := user_entry(rec, content):
            yield entry
        for block in blocks:
            if block.get("type") == "tool_result" and block.get("tool_use_id") in asked:
                tool, tool_input, at = asked[block["tool_use_id"]]
                if reply := answer_text(tool, tool_input, rec, block):
                    yield "answer", f"(asked {at[:16]})\n{reply}"
    elif rec.get("type") == "assistant":
        for block in blocks:
            if block.get("type") == "text" and (block.get("text") or "").strip():
                yield "claude", clip(block["text"].strip(), CLAUDE_LIMIT)
            if block.get("type") != "tool_use":
                continue
            tool, tool_input = block.get("name"), block.get("input") or {}
            asked[block.get("id")] = (tool, tool_input, rec.get("timestamp") or "")
            if tool in ("AskUserQuestion", "ExitPlanMode"):
                yield "question", clip(questions_text(tool_input), QUESTION_LIMIT)
            elif tool in ("Agent", "Task"):
                head = f"[{tool_input.get('subagent_type', '')}/{tool_input.get('model', '')}] {tool_input.get('description', '')}"
                yield "brief", f"{head}\n{clip(tool_input.get('prompt') or '', BRIEF_LIMIT)}"
            elif tool == "SendMessage":
                yield "brief", f"[to {tool_input.get('to', '')}]\n{clip(str(tool_input.get('message') or ''), BRIEF_LIMIT)}"


def queued_entry(rec):
    """A message typed while Claude was working, as (text, id), or None for anything else in the queue."""
    item = rec.get("attachment")
    if not isinstance(item, dict) or item.get("type") != "queued_command":
        return None
    origin = item.get("origin")
    text = plain_text(item.get("prompt")).strip()
    if isinstance(origin, dict) and origin.get("kind") != "human" or not text or text.startswith(NOISE):
        return None
    return text, item.get("delivery_id") or item.get("source_uuid")


def read_session(path):
    session, asked = Session(path), {}
    with open(path, encoding="utf-8", errors="replace") as lines:
        for line in lines:
            try:
                rec = json.loads(line)
            except ValueError:
                continue
            if not isinstance(rec, dict) or rec.get("isSidechain"):
                continue
            at = (rec.get("timestamp") or "")[:16]
            for value, known in ((rec.get("cwd"), session.folders), (rec.get("gitBranch"), session.branches)):
                if value and value not in known:
                    known.append(value)
            if queued := queued_entry(rec):
                text, uid = queued
                session.entries.append(Entry("midwork", at, text, uid or f"{at} {text}"))
            for i, (kind, text) in enumerate(record_entries(rec, asked)):
                session.entries.append(Entry(kind, at, text, f"{rec.get('uuid') or at + text}#{i}"))
    return session


def read_sessions(keep):
    """Sessions that `keep` accepts, oldest first, and the logs that could not be opened."""
    sessions, unreadable = [], []
    for path in sorted(claude_home().glob("projects/*/*.jsonl")):
        try:
            session = read_session(path)
        except OSError as e:
            unreadable.append(f"{path} ({e.strerror})")
            continue
        if session.entries and keep(session):
            sessions.append(session)
    sessions.sort(key=lambda s: (min(e.at for e in s.entries), s.id))
    return sessions, unreadable


def drop_copies(sessions):
    """A forked or resumed session repeats the log it came from. Keep each entry in the oldest session."""
    owner = {}
    for s in sessions:
        fresh = []
        for e in s.entries:
            if e.uid not in owner:
                owner[e.uid] = s.id
                fresh.append(e)
            elif owner[e.uid] != s.id:
                s.copied_from[owner[e.uid][:8]] += 1
        s.entries = fresh


# Writing


def tilde(path):
    return str(path).replace(str(Path.home()), "~", 1)


def some(items, limit=3):
    shown = ", ".join(items[:limit])
    return shown + (f" and {len(items) - limit} more" if len(items) > limit else "")


def index_lines(s):
    n = s.count
    first = next((e.text for e in s.entries if e.kind in ("typed", "midwork")), "")
    first = SECRET.sub("[possible secret]", " ".join(first.split()))
    yield (f"{s.id[:8]}  {s.entries[0].at} .. {s.entries[-1].at}  typed {n('typed')}, commands {n('command')}, "
           f"mid-work {n('midwork')}, answers {n('answer')}, interrupts {n('interrupt')}, Claude {n('claude')}, "
           f"{s.path.stat().st_size / 1e6:.1f} MB")
    yield f"    folder  {some([tilde(f) for f in s.folders]) or s.path.parent.name}"
    yield f"    branch  {some(s.branches) or 'none'}"
    yield f"    first   {first[:160] or '(nothing typed)'}"
    for kind, what in (("suggestion", "accepted suggestions, not the user's own words"), ("program", "prompts sent by a program")):
        if n(kind):
            yield f"    note    {n(kind)} {what}"
    for other, count in s.copied_from.items():
        yield f"    note    {count} entries it shares with {other} are kept only there"


def write_session(s, out):
    folder = s.path.parent.name.removeprefix(dashed(str(Path.home()))).strip("-") or "home"
    name = f"{s.entries[0].at.replace(':', '')}_{folder[-60:]}_{s.id[:8]}"
    head = (f"# Session {s.id[:8]}\n\nFolder: {some([tilde(f) for f in s.folders])}\nBranch: {some(s.branches)}\n"
            f"Times are UTC. Trimmed: Claude's text at {CLAUDE_LIMIT} characters, briefs at {BRIEF_LIMIT}, "
            f"questions at {QUESTION_LIMIT}. Text inside pasted_content tags was pasted, not written by the user.\n")
    for suffix in ("user", "dialog", "answers"):
        parts = [f"\n\n### {KINDS[e.kind][0]} {e.at}\n{e.text}\n" for e in s.entries if suffix in KINDS[e.kind][1]]
        if parts:
            path = out / f"{name}.{suffix}.md"
            save(path, head + "".join(parts))
            yield path


def read_history():
    """The prompt history by project: {folder: [(time, session id, text)]}."""
    projects, path = defaultdict(list), claude_home() / "history.jsonl"
    if not path.exists():
        return projects
    for line in open(path, encoding="utf-8", errors="replace"):
        try:
            rec = json.loads(line)
            at = datetime.datetime.fromtimestamp(rec["timestamp"] / 1000, datetime.timezone.utc)
        except (ValueError, KeyError, TypeError):
            continue
        text = rec.get("display") or ""
        for n, paste in (rec.get("pastedContents") or {}).items():
            body = paste.get("content")
            stored = claude_home() / "paste-cache" / f"{paste.get('contentHash')}.txt"
            if not body and stored.exists():
                body = stored.read_text(encoding="utf-8", errors="replace")
            text += f"\n[paste {n}]\n{clip(body, PASTE_LIMIT)}" if body else f"\n[paste {n} was not saved]"
        projects[rec.get("project") or "unknown"].append((at.strftime("%Y-%m-%dT%H:%M"), rec.get("sessionId") or "", text))
    return projects


def write_history(args, out, report):
    projects = read_history()
    alive = {p.stem for p in claude_home().glob("projects/*/*.jsonl")}
    chosen = {p: rows for p, rows in projects.items() if matches(args.match, p)}
    report("", "Prompt history, the user's side only")
    for project, rows in sorted(chosen.items(), key=lambda item: min(item[1])):
        rows = sorted(r for r in rows if in_range(r[0], args.since, args.until))
        if not rows:
            continue
        lost = [r for r in rows if r[1] not in alive]
        summary = f"{len(rows)} prompts, {rows[0][0]} .. {rows[-1][0]}. "
        if not lost:
            summary += "All of them still have a transcript."
        elif len(lost) == len(rows):
            summary += "None of them has a transcript any more."
        else:
            summary += f"{len(lost)} of them have no transcript any more, {lost[0][0]} .. {lost[-1][0]}."
        path = out / "history" / f"{tilde(project).replace('/', '-').strip('~-') or 'home'}.prompts.md"
        path.parent.mkdir(exist_ok=True)
        save(path, f"# Prompts typed in {tilde(project)}\n\n{summary}\nTimes are UTC. Pastes are trimmed at {PASTE_LIMIT} characters.\n"
             + "".join(f"\n\n### {at} {sid[:8]}\n{text}\n" for at, sid, text in rows))
        report(f"  {tilde(project)}", f"    {summary}")
        yield path
    if others := len(projects) - len(chosen):
        report(f"  {others} other projects did not match. Run without --match to list them.")


def secret_places(path):
    """Line numbers, or ranges for a key block. Never the text."""
    lines = path.read_text(encoding="utf-8", errors="replace").split("\n")
    n = 0
    while n < len(lines):
        start = n
        if SECRET.search(lines[n]):
            if "PRIVATE KEY" in lines[n]:
                while n + 1 < len(lines) and "-----END" not in lines[n] and not lines[n + 1].startswith("### "):
                    n += 1
            yield f"{path}:{start + 1}" + (f"-{n + 1}" if n > start else "")
        n += 1


def list_projects():
    sessions, unreadable = read_sessions(lambda s: True)
    by_folder = defaultdict(list)
    for s in sessions:
        by_folder[s.path.parent.name].append(s)
    print("Projects with transcripts")
    for name, group in sorted(by_folder.items()):
        print(f"  {min(e.at for s in group for e in s.entries)[:10]} .. {max(e.at for s in group for e in s.entries)[:10]}  {len(group):4d} sessions  {name}")
    print("\nProjects in the prompt history")
    for project, rows in sorted(read_history().items()):
        print(f"  {min(rows)[0][:10]} .. {max(rows)[0][:10]}  {len(rows):4d} prompts   {tilde(project)}")
    print_unreadable(unreadable)


def print_unreadable(paths):
    if paths:
        print("\nCould not be opened, so not counted:", *paths, sep="\n  ")


def git_root(path):
    return next((p for p in (path, *path.parents) if (p / ".git").exists()), None)


def output_folder(args):
    if args.out:
        return Path(args.out).expanduser().resolve()
    stamp = datetime.datetime.now().strftime("%Y-%m-%d-%H%M%S")
    out = (Path.home() / "session-mining" / f"{stamp}-{dashed(args.match[0]).strip('-')}").resolve()
    if root := git_root(out):
        sys.exit(f"{out} is inside the git repository {root}. Name a folder outside it with --out.")
    return out


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--match", nargs="+", help="parts of a project folder name or working folder, any case")
    p.add_argument("--since", type=lambda d: str(datetime.date.fromisoformat(d)), help="first day to keep, YYYY-MM-DD, UTC")
    p.add_argument("--until", type=lambda d: str(datetime.date.fromisoformat(d)), help="last day to keep, YYYY-MM-DD, UTC")
    p.add_argument("--out", help="folder to write to")
    p.add_argument("--history", action="store_true", help="also split the prompt history by project")
    p.add_argument("--scan-secrets", action="store_true", help="list file and line of anything that looks like a token or key")
    args = p.parse_args()
    sys.stdout.reconfigure(errors="replace")
    if not args.match:
        return list_projects()

    out = output_folder(args)
    sessions, unreadable = read_sessions(lambda s: matches(args.match, s.path.parent.name, *s.folders))
    oldest = min((e.at for s in sessions for e in s.entries if e.at), default=None)
    drop_copies(sessions)
    copies = [s.id[:8] for s in sessions if not s.entries]
    for s in sessions:
        s.entries = sorted((e for e in s.entries if in_range(e.at, args.since, args.until)), key=lambda e: e.at)
    sessions = [s for s in sessions if s.entries]

    index = []

    def report(*lines):
        index.extend(lines)
        print(*lines, sep="\n")

    report(f"{len(sessions)} sessions match {' '.join(args.match)}, from {args.since or 'the start'} to {args.until or 'now'}. Times are UTC.",
           f"The oldest transcript that matches starts {oldest or '(none found)'}. Claude Code deletes transcripts after about 30 days.",
           "typed: messages the user wrote. mid-work: typed while Claude was working and read in the same turn. answers: option prompts answered or declined.",
           "Claude: pieces of text Claude wrote to the user.", "")
    for s in sessions:
        report(*index_lines(s))
    if copies:
        report(f"Left out, because they only repeat another session: {', '.join(copies)}")
    total = Counter(e.kind for s in sessions for e in s.entries)
    report("", "Total  " + ", ".join(f"{name} {total[k]}" for k, name in (
        ("typed", "typed"), ("command", "commands"), ("midwork", "mid-work"), ("answer", "answers"),
        ("interrupt", "interrupts"), ("suggestion", "accepted suggestions"), ("claude", "Claude"), ("brief", "briefs"))))

    out.mkdir(parents=True, exist_ok=True, mode=0o700)
    written = [path for s in sessions for path in write_session(s, out)]
    if args.history:
        written += write_history(args, out, report)
    index_file = out / "INDEX.md"
    save(index_file, "```\n" + "\n".join(index) + "\n```\n")
    written.append(index_file)

    print_unreadable(unreadable)
    if args.scan_secrets:
        places = [place for path in written for place in secret_places(path)]
        print(f"\n{len(places)} places look like a token or a private key" + (":" if places else "."), *places, sep="\n  ")
    print(f"\nWrote {len(written)} files to {out}")
    if root := git_root(out):
        print(f"WARNING: that folder is inside the git repository {root}. These files are private, do not commit them.")


if __name__ == "__main__":
    main()
