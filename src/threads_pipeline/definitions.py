"""What the container with the code loads."""

from .jobs import Pipeline, definitions

defs = definitions(Pipeline.in_container())
