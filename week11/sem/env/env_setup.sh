python -m venv sem11_demo_env
source sem11_demo_env/bin/activate
pip install -r requirements.txt
python -m ipykernel install --user --name=sem11_demo_env --display-name "Python (sem11_demo_env)"
cd ..
jupyter notebook
