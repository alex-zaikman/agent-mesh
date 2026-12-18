"""Configure contextual text and JSON logging.

Use configure.configure() for the built-in handler. With application-owned
logging, attach context.ContextFilter to the emitting handler. For queued
logging, attach it to the producer's QueueHandler so a listener can format
trace_id after the request scope has exited.
"""
