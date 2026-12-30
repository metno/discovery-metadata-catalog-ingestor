# Local Solr for tests/test_dist/test_solr_integration.py.
# Mirrors the Dockerfile in metno/metsis-solr-configset (v4.0.0), but
# with a pinned Solr version and the default heap. The configset and
# OpenNLP models are mounted at runtime by run_solr_local.sh.
ARG SOLR_VERSION=9.11.0
FROM docker.io/library/solr:${SOLR_VERSION}

# The schema uses spatialContextFactory="JTS", which needs this jar
ARG JTS_VERSION=1.20.0
ARG JTS_SHA256=6a783d8f9dba3d3cf7265435f134402f63c05838aa6cbcc4297ad3a5b2842baf
ARG JTS_JAR=/opt/solr/server/solr-webapp/webapp/WEB-INF/lib/jts-core-${JTS_VERSION}.jar

ENV SOLR_MODULES=ltr,clustering,analysis-extras,scripting,langid

USER root
RUN curl -fsSL -o "${JTS_JAR}" \
        "https://github.com/locationtech/jts/releases/download/${JTS_VERSION}/jts-core-${JTS_VERSION}.jar" \
    && echo "${JTS_SHA256}  ${JTS_JAR}" | sha256sum -c -
USER solr
