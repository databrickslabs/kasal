"""Turn a flow configuration's starting points, listeners and routers into tasks.

``FlowProcessorManager`` (``modules/flow_processors.py``) is the entry point. Each
element kind has its own module here (``starting_points``, ``listeners``,
``routers``); they share ``task_build`` (load a task and its agent, then build the
runtime objects) and ``canvas`` (find a task's node and agent in the crew canvas).
"""
