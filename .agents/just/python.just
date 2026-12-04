# Written by just install. Do not edit: the next just install writes it again.
# The recipes of the python profile: just python NAME. They run in the folder of the project.
set positional-arguments
set working-directory := '../..'
# A module has settings of its own, so it sets jlog as its shell too
set shell := ["jlog", "sh", "-cu"]

import? 'python/base.just'
import? 'python/lint.just'
import? 'python/test.just'
import? 'python/docstring.just'
import? 'python/api.just'

# Every check of the python profile that is installed: fmt-check, lint, test, coverage-check, docstring-check, api-check
verify: fmt-check lint test coverage-check docstring-check api-check
