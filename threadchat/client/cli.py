"""The interactive terminal UI.

prompt_toolkit's patch_stdout keeps the input line intact while messages
arrive from the network thread (plain input() would get garbled).
"""

from __future__ import annotations

from prompt_toolkit import PromptSession
from prompt_toolkit.patch_stdout import patch_stdout

from threadchat.common.chat import ChatEvent, Kind
from threadchat.common.config import DEFAULT_CHANNEL
from threadchat.common.messages import Op

from . import render
from .session import ClientSession, RequestFailed

HELP = """\
commands:
  <text>                  post to the current channel
  /reply <id> <text>      reply in the thread of message <id>
  /react <id> <emoji>     react to a message
  /edit <id> <text>       edit your own message
  /delete <id>            delete your own message
  /join <channel>         join a channel and switch to it
  /leave [channel]        leave a channel (default: the current one)
  /history                show the current channel with its threads
  /who                    who is online in the current channel
  /quit                   leave the chat
<id> is the short ID in [brackets]; any unique prefix of at least 3 characters works."""


class UserError(Exception):
    pass


class ChatCLI:
    def __init__(self, session: ClientSession) -> None:
        self.session = session
        self.channel: str | None = None

    # --- callbacks from the session (network thread) -------------------------------------

    def show_event(self, ev: ChatEvent) -> None:
        if ev.author == self.session.username and ev.kind in (Kind.ONLINE, Kind.JOIN):
            return  # our own login/join is shown by the command itself
        with self.session.lock:
            line = render.event_line(ev, self.session.chatlog, self.channel)
        if line:
            print(line)

    def show_status(self, text: str) -> None:
        print(f"! {text}")

    # --- main loop ----------------------------------------------------------------------------

    def run(self) -> None:
        self._switch_to(DEFAULT_CHANNEL)
        print("type /help for commands")
        prompt = PromptSession()
        with patch_stdout(raw=True):
            while True:
                try:
                    line = prompt.prompt(lambda: f"{self.session.username}@#{self.channel or '-'}> ")
                except (EOFError, KeyboardInterrupt):
                    break
                if not self.handle(line.strip()):
                    break
        self.session.close()

    def handle(self, line: str) -> bool:
        """Run one input line. Returns False when the user quits."""
        if not line:
            return True
        try:
            if not line.startswith("/"):
                self._post(line)
                return True
            cmd, _, rest = line.partition(" ")
            rest = rest.strip()
            if cmd in ("/quit", "/exit"):
                return False
            handler = {
                "/help": lambda r: print(HELP),
                "/reply": self._reply,
                "/react": self._react,
                "/edit": self._edit,
                "/delete": self._delete,
                "/join": self._switch_to,
                "/leave": self._leave,
                "/history": lambda r: self._history(),
                "/who": lambda r: self._who(),
            }.get(cmd)
            if handler is None:
                raise UserError(f"unknown command {cmd}, try /help")
            handler(rest)
        except UserError as exc:
            print(f"! {exc}")
        except RequestFailed as exc:
            print(f"! server: {exc}")
        except (ConnectionError, TimeoutError) as exc:
            print(f"! {exc}")
        return True

    # --- commands ------------------------------------------------------------------------------

    def _need_channel(self) -> str:
        if self.channel is None:
            raise UserError("join a channel first: /join <channel>")
        return self.channel

    def _resolve(self, prefix: str) -> str:
        if len(prefix) < 3:
            raise UserError("give at least 3 characters of the message id")
        with self.session.lock:
            matches = self.session.chatlog.resolve(prefix)
        if not matches:
            raise UserError(f"no message with id {prefix}")
        if len(matches) > 1:
            raise UserError(f"id {prefix} is ambiguous, type more characters")
        return matches[0]

    @staticmethod
    def _split(rest: str, usage: str) -> tuple[str, str]:
        ident, _, text = rest.partition(" ")
        if not ident or not text.strip():
            raise UserError(f"usage: {usage}")
        return ident, text.strip()

    def _post(self, text: str) -> None:
        self.session.request(Op.POST, channel=self._need_channel(), text=text)

    def _reply(self, rest: str) -> None:
        ident, text = self._split(rest, "/reply <id> <text>")
        self.session.request(Op.REPLY, target=self._resolve(ident), text=text)

    def _react(self, rest: str) -> None:
        ident, emoji = self._split(rest, "/react <id> <emoji>")
        self.session.request(Op.REACT, target=self._resolve(ident), emoji=emoji)

    def _edit(self, rest: str) -> None:
        ident, text = self._split(rest, "/edit <id> <text>")
        self.session.request(Op.EDIT, target=self._resolve(ident), text=text)

    def _delete(self, rest: str) -> None:
        if not rest:
            raise UserError("usage: /delete <id>")
        self.session.request(Op.DELETE, target=self._resolve(rest.split()[0]))

    def _switch_to(self, channel: str) -> None:
        channel = channel.strip().lstrip("#")
        if not channel or " " in channel:
            raise UserError("usage: /join <channel>")
        with self.session.lock:
            joined = channel in self.session.chatlog.channels.get(self.session.username, set())
        if not joined:
            self.session.request(Op.JOIN, channel=channel)
        self.channel = channel
        print(f"--- #{channel} ---")
        self._history(fetch=False)

    def _leave(self, rest: str) -> None:
        channel = (rest or self._need_channel()).lstrip("#")
        self.session.request(Op.LEAVE, channel=channel)
        print(f"left #{channel}")
        if channel == self.channel:
            self.channel = None

    def _history(self, fetch: bool = True) -> None:
        channel = self._need_channel()
        if fetch:
            self.session.request(Op.HISTORY, channel=channel)  # merged into the local log
        with self.session.lock:
            lines = render.thread_lines(self.session.chatlog, channel)
        print("\n".join(lines))

    def _who(self) -> None:
        channel = self._need_channel()
        users = self.session.request(Op.WHO, channel=channel).get("users", [])
        print(f"online in #{channel}: {', '.join(users) or 'nobody'}")
