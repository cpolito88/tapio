# Security policy

tapio opens network listeners, authenticates peers in a handshake, and decodes
frames that arrive on a socket. A problem in any of these can let someone reach
actors they should not. Please report it privately, as described below, and
not in a public issue.

## Supported versions

tapio is 0.x. Only the latest release receives security fixes. A fix ships as
a new release from `main`, and older releases are not patched. Upgrade to the
latest release to get a fix.

## Reporting a vulnerability

Use GitHub's private vulnerability reporting:
[open a report](https://github.com/cpolito88/tapio/security/advisories/new).
Only the maintainers can read it.

A useful report says:

- which version or commit you tested;
- the settings the node ran with (bind host, secret, TLS, management port);
- what an attacker needs: network access only, or a peer that has passed the
  handshake;
- the steps or the code to reproduce it, and what happened.

Please do not test against systems you do not own.

## What to expect

- We acknowledge the report within 7 days.
- We send a first assessment within 14 days: whether we can reproduce it,
  whether it is in scope, and how severe we think it is.
- We aim to release a fix within 90 days of the report. A severe problem gets
  a release as soon as the fix is ready.
- We keep you informed while we work on it, in the private report.
- We publish a GitHub security advisory when the fixed release is out, and
  request a CVE through it where one applies. We credit you in the advisory,
  unless you ask us not to.

If we decide the report is not a vulnerability, we say why in the report, and
you are free to open a public issue about it.

## Scope

In scope is the code shipped in the `tapio-py` package, in particular:

- **Remoting**: the listener, the bind rules that refuse an insecure
  configuration, and the associations between nodes.
- **The handshake**: authentication with the shared secret, TLS, and anything
  that lets a peer skip or weaken either.
- **The wire format**: frame decoding, frame size limits, and how a type key on
  a frame is resolved. A type key is a registry key, never an import path, so
  anything that makes a frame import or run code it names is in scope.
- **The management port**: authentication of the operator, its TLS, and its
  connection and time limits.
- **Remote spawning**: anything that starts a factory a spawner does not offer.
- **Cluster messages from peers**: anything that lets a peer do what the docs
  say it cannot, such as making a node leave from across a link.

Out of scope:

- What an authenticated peer can do by design. A peer that has passed the
  handshake is trusted: it can send any registered message to any actor whose
  path it knows. [The security notes](docs/security.md#what-is-left-to-you)
  explain this.
- A deployment that goes against the security notes, such as a remoting port
  open to the public internet.
- A vulnerability in a dependency. Report it to that project. If tapio needs to
  raise a minimum version because of it, a public issue is fine, since the
  advisory is already public.
- `examples/`, `docs/` and `tests/`, which are not shipped. A problem there is
  welcome as a public issue.

## Security notes

[docs/security.md](docs/security.md) describes how the ports a node opens are
protected, and what is left to you when you deploy one. It is also on the
documentation site:
[Security](https://cpolito88.github.io/tapio/security/).
