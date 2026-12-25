"""Assistant of the console: an AgentEngine instance whose workflow answers one message per run, about the other
instances and their runs, the framework and its configuration.

The console (`ui.server`) only reaches it over HTTP. It only reads the other instances; it proposes
configuration changes and never applies them.
"""
