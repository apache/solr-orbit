# SPDX-License-Identifier: Apache-2.0
#
# The OpenSearch Contributors require contributions made to
# this file be licensed under the Apache-2.0 license or a
# compatible open source license.

import os
import subprocess
import sys
import time
import unittest
from unittest import TestCase
from unittest.mock import patch

import psutil
import thespian.actors

from solrorbit import actor


def _start_detached_copy():
    """A copy of this process that is not its child, started the way Thespian starts its admin process."""
    read_end, write_end = os.pipe()
    first = os.fork()
    if first == 0:
        os.setsid()
        second = os.fork()
        if second == 0:
            time.sleep(60)
            os._exit(0)
        os.write(write_end, str(second).encode())
        os._exit(0)
    os.waitpid(first, 0)
    pid = int(os.read(read_end, 32))
    os.close(read_end)
    os.close(write_end)
    return psutil.Process(pid)


@unittest.skipUnless(hasattr(os, "fork"), "needs fork")
class BootstrapActorSystemTests(TestCase):
    def test_a_system_that_does_not_come_up_leaves_no_process_behind(self):
        started = []

        def start_and_fail(*args, **kwargs):
            # the admin process is running, but its confirmation does not arrive in time
            started.append(_start_detached_copy())
            started.append(psutil.Process(subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"]).pid))
            raise thespian.actors.InvalidActorAddress("ActorAddr-(T|:1900)", "not a valid ActorSystem admin")

        earlier = _start_detached_copy()
        try:
            # the logging configuration is read from the home directory, which a test machine need not have
            with patch("solrorbit.log.load_configuration"), patch("thespian.actors.ActorSystem", side_effect=start_and_fail):
                with self.assertRaises(thespian.actors.InvalidActorAddress):
                    actor.bootstrap_actor_system(prefer_local_only=True)

            admin, other = started
            self.assertFalse(admin.is_running() and admin.status() != psutil.STATUS_ZOMBIE, "the admin is still running")
            self.assertTrue(other.is_running(), "a process with another command line was stopped")
            self.assertTrue(earlier.is_running(), "a process started before the actor system was stopped")
        finally:
            for process in started + [earlier]:
                try:
                    process.kill()
                except psutil.NoSuchProcess:
                    pass
