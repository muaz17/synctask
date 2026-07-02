"""SyncTask - A distributed collaborative To-Do list.

Distributed Systems project, University of Stuttgart, SS26, Group 18
(Muaz Becirovic, Kaan Oezdemir, Driard Loshaj).

Pure Python standard library implementation of a hybrid client-server /
peer-to-peer system featuring dynamic discovery (UDP broadcast), leader
election (hardened LCR), reliable totally-ordered multicast (sequencer +
in-order delivery with NACK retransmission) and crash/omission fault
tolerance (heartbeats, quorum commit, primary-backup replication).
"""

__version__ = "1.0.0"
