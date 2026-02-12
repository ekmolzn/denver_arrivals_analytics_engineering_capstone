FROM astrocrpublic.azurecr.io/runtime:3.1-9

# USER root
# COPY ./dbt_project ./dbt_project
# COPY --chown=astro:0 . .

# Install dbt into a virtual environment for Cosmos

#RUN python -m venv dbt_venv && \
#    source dbt_venv/bin/activate && \
#    pip install --no-cache-dir -r dbt_project/dbt-requirements.txt && \
#    source dbt_project/dbt.env && \
#    cd dbt_project && dbt deps && cd .. && \
#    deactivate

##This is necessary to run lightgbm, cuz LightGBM uses native C++ code.
USER root

RUN apt-get update && \
    apt-get install -y libgomp1 && \
    apt-get clean

USER astro

