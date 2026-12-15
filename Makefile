.PHONY: demo test replay
demo:
	python run.py --generate --transactions 25000
test:
	python -m unittest discover -v
replay:
	python run.py
