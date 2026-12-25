"""Read-only host for the AgentEngine console: login, instance reports and logs.

Standard library only. It talks to instances over HTTP and never imports `agentengine`, so one console can
observe instances that run different framework versions.
"""
