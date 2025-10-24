venv: .venv/touch-venv requirements

.venv/touch-venv:
	test -d .venv || python3.11 -m venv .venv
	. .venv/bin/activate; pip install -U pip
	touch .venv/touch-venv

requirements: .venv/touch-requirements

.venv/touch-requirements: requirements.txt
	. .venv/bin/activate; pip install -r requirements.txt
	touch .venv/touch-requirements

check:
	. .venv/bin/activate; python -m black --check src
	. .venv/bin/activate; python -m flake8 src

test:
	. .venv/bin/activate; python -m pytest tests -vv -s

fix:
	. .venv/bin/activate; python -m black src