# Base image
FROM apache/airflow:3.0.6

# Defini chemen Airflow
ENV AIRFLOW_HOME=/opt/airflow

# Chanje nan root pou enstale OS packages
USER root

# Enstale zouti nesesè (unzip enkli)
RUN apt-get update -qq && \
    apt-get install -y --no-install-recommends \
        vim \
        curl \
        unzip \
        lsb-release \
        apt-transport-https \
        git \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Retounen user airflow (evite pwoblèm pèmisyon nan runtime)
USER ${AIRFLOW_UID}

# Mete requirements Python
COPY requirements.txt ${AIRFLOW_HOME}/requirements.txt
RUN pip install --no-cache-dir -r ${AIRFLOW_HOME}/requirements.txt

# Mete Airflow home
WORKDIR ${AIRFLOW_HOME}

# Kopi scripts epi mete permission
COPY scripts/ ./scripts/
RUN chmod +x ./scripts/* || true   # si gen scripts shell, fè yo executable

# Retounen user airflow pou runtime
USER ${AIRFLOW_UID}
