"""Tk building blocks: dark text boxes that keep the reader's place, and the feed
tabs (Status changes, Communication). Lines that report a problem are red."""
import collections
import tkinter as tk
from tkinter import ttk

FEED_LINES = 3000        # lines kept in the Status changes and Communication tabs
BAD_WORDS = ("ERROR", "Warning", "silent", "QUARANTINED", "quarantined", "FLUSH", "STOP",
             "REFUSED", "refused", "not reachable", "LATE")


def is_bad(line):
    """Lines shown in red."""
    return any(word in line for word in BAD_WORDS) or "failed" in line.lower()


def text_box(parent, wrap="none"):
    frame = ttk.Frame(parent)
    frame.pack(fill="both", expand=True)
    text = tk.Text(frame, wrap=wrap, font=("Consolas", 9), bg="#111", fg="#ddd",
                   insertbackground="#ddd")
    scroll = ttk.Scrollbar(frame, command=text.yview)
    text.configure(yscrollcommand=scroll.set, state="disabled")
    scroll.pack(side="right", fill="y")
    text.pack(fill="both", expand=True)
    text.tag_configure("error", foreground="#ff7070")
    return text


def following(widget, log=True):
    """The reader is at the end. A log box in a tab never shown yet is only one
    pixel high (its view looks scrolled up), so it counts as at the end."""
    return (log and widget.winfo_height() <= 1) or widget.yview()[1] >= 0.999


def set_text(widget, content, log=True):
    """Replace the text but keep the reader's place: at the end it follows new
    lines; scrolled up, the same lines stay in view. It never scrolls sideways.
    A page (log=False) opens at the top."""
    if widget.get("1.0", "end-1c") == content:
        return
    at_end = following(widget, log)
    top = int(widget.index("@0,0").split(".")[0])
    anchor = widget.get(f"{top}.0", f"{top}.end")  # the line the reader sees on top
    left = widget.xview()[0]
    widget.configure(state="normal")
    widget.delete("1.0", "end")
    widget.insert("1.0", content)
    lines = content.splitlines()
    for i, line in enumerate(lines, start=1):
        if is_bad(line):
            widget.tag_add("error", f"{i}.0", f"{i}.end")
    widget.configure(state="disabled")
    if at_end:
        widget.yview_moveto(1.0)
    else:  # the same line on top, nearest to where it was (old log lines drop out)
        same = [i for i, line in enumerate(lines, start=1) if anchor and line == anchor]
        widget.yview(f"{min(same, key=lambda i: abs(i - top)) if same else top}.0")
    widget.xview_moveto(left)


def append_lines(widget, lines):
    """Add lines at the end (for tabs that only grow), keeping FEED_LINES."""
    at_end = following(widget)
    widget.configure(state="normal")
    for line in lines:
        widget.insert("end", line + "\n", ("error",) if is_bad(line) else ())
    extra = int(widget.index("end-1c").split(".")[0]) - 1 - FEED_LINES
    if extra > 0:
        widget.delete("1.0", f"{extra + 1}.0")
    widget.configure(state="disabled")
    if at_end:
        widget.yview_moveto(1.0)


class Feed:
    """A tab of lines, newest last, each with its machine (None: about everything).
    New lines are appended; all are drawn again only when the filter changes."""

    def __init__(self, parent, about):
        ttk.Label(parent, text=about, wraplength=600, justify="left").pack(anchor="w")
        bar = ttk.Frame(parent)
        bar.pack(fill="x")
        self.summary = tk.StringVar()
        ttk.Label(bar, textvariable=self.summary, font=("Segoe UI", 9, "bold")).pack(side="left")
        self.only_selected = tk.BooleanVar(value=False)
        ttk.Checkbutton(bar, text="Selected machine only", variable=self.only_selected
                        ).pack(side="right")
        self.text = text_box(parent)
        self.lines = collections.deque(maxlen=FEED_LINES)
        self.new = []
        self.machine = None  # whose lines are drawn; None: everyone's

    def add(self, machine, line):
        self.lines.append((machine, line))
        if self.machine is None or machine in (None, self.machine):
            self.new.append(line)

    def show(self, selected):
        machine = selected if self.only_selected.get() else None
        if machine != self.machine:
            self.machine = machine
            set_text(self.text, "".join(
                line + "\n" for owner, line in self.lines if machine is None or owner in (None, machine)))
        elif self.new:
            append_lines(self.text, self.new)
        self.new = []
