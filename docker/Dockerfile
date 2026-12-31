# syntax=docker/dockerfile:1

ARG java_version=25
ARG java_download_version=${java_version}
ARG java_download_base_url=https://download.oracle.com/java

# The jars and the UI are the same for every architecture: build them once, on the platform of the builder.
FROM --platform=$BUILDPLATFORM gradle:jdk${java_version} AS build

ARG java_version
USER root
RUN apt-get update && apt-get upgrade -y && apt-get install -y --no-install-recommends git ca-certificates
RUN mkdir /cruise-control
COPY . /cruise-control
RUN cd /cruise-control && echo && ./gradlew --console=plain --no-daemon -i -PjavaVersion="${java_version}" clean jar copyDependantLibs


RUN if [ ! -f /cruise-control/cruise-control/build/libs/cruise-control.jar ]; then \
  mv -v /cruise-control/cruise-control/build/libs/cruise-control-*.jar \
    /cruise-control/cruise-control/build/libs/cruise-control.jar; \
  fi
RUN if [ ! -f /cruise-control/cruise-control/build/dependant-libs/cruise-control-metrics-reporter.jar ]; then \
  mv -v /cruise-control/cruise-control/build/dependant-libs/cruise-control-metrics-reporter-*.jar \
    /cruise-control/cruise-control/build/dependant-libs/cruise-control-metrics-reporter.jar; \
  fi

FROM --platform=$BUILDPLATFORM node:26 AS ui
RUN mkdir /src && cd /src && git clone https://github.com/amuraru/cruise-control-ui.git
WORKDIR /src/cruise-control-ui
RUN git fetch origin
RUN git checkout master
RUN git pull
RUN git rev-parse HEAD
RUN npm install --global "npm@$(node -p 'require("./package.json").engines.npm')" --no-audit --no-fund
RUN npm ci --no-audit --no-fund
RUN npm run build

# Adapted from https://github.com/docker-library/openjdk/blob/master/28/slim-trixie/Dockerfile
FROM debian:stable-slim

ARG java_version
ARG java_download_version
ARG java_download_base_url
ARG SOURCE_REF
ARG SOURCE_TYPE
ARG DOCKERFILE_PATH
ARG VERSION

RUN set -eux; \
	apt-get update; \
	apt-get install -y --no-install-recommends \
		ca-certificates p11-kit procps \
	; \
	rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/local/openjdk-${java_version}
ENV PATH=$JAVA_HOME/bin:$PATH

# Default to UTF-8 file.encoding
ENV LANG=C.UTF-8
ENV JAVA_VERSION=${java_version}
RUN --mount=type=secret,id=JAVA_DOWNLOAD_APIKEY,env=JAVA_DOWNLOAD_APIKEY \
	set -eux; \
	\
	case "$java_download_base_url" in \
		https://download.oracle.com/*) java_download_base_url="${java_download_base_url}/${java_version}/latest" ;; \
		*) java_download_base_url="${java_download_base_url}/${java_version}" ;; \
	esac; \
	\
	arch="$(dpkg --print-architecture)"; \
	case "$arch" in \
		'amd64') \
			downloadUrl="${java_download_base_url}/jdk-${java_download_version}_linux-x64_bin.tar.gz"; \
			downloadSha256="${downloadUrl}.sha256"; \
			;; \
		'arm64') \
			downloadUrl="${java_download_base_url}/jdk-${java_download_version}_linux-aarch64_bin.tar.gz"; \
			downloadSha256="${downloadUrl}.sha256"; \
			;; \
		*) echo >&2 "error: unsupported architecture: '$arch'"; exit 1 ;; \
	esac; \
	\
	savedAptMark="$(apt-mark showmanual)"; \
	apt-get update; \
	apt-get install -y --no-install-recommends \
		curl \
	; \
	rm -rf /var/lib/apt/lists/*; \
	\
	set --; \
	if [ -n "${JAVA_DOWNLOAD_APIKEY:+set}" ]; then \
		set -- --variable '%JAVA_DOWNLOAD_APIKEY' --expand-header 'Authorization: Bearer {{JAVA_DOWNLOAD_APIKEY}}'; \
	fi; \
	curl --fail --location "$@" --output openjdk.tgz "$downloadUrl"; \
	SHA256="$(curl --fail --silent --show-error --location "$@" "$downloadSha256")"; \
	echo "$SHA256 *openjdk.tgz" | sha256sum --strict --check -; \
	\
	mkdir -p "$JAVA_HOME"; \
	tar --extract \
		--file openjdk.tgz \
		--directory "$JAVA_HOME" \
		--strip-components 1 \
		--no-same-owner \
	; \
	rm openjdk.tgz*; \
	\
# jmods is only for jlink, and src.zip only for development: 130 MB that the service does not use
	rm -rf "$JAVA_HOME/jmods" "$JAVA_HOME/lib/src.zip"; \
	\
	apt-mark auto '.*' > /dev/null; \
	[ -z "$savedAptMark" ] || apt-mark manual $savedAptMark > /dev/null; \
	apt-get purge -y --auto-remove -o APT::AutoRemove::RecommendsImportant=false; \
	\
# update "cacerts" bundle to use Debian's CA certificates (and make sure it stays up-to-date with changes to Debian's store)
# see https://github.com/docker-library/openjdk/issues/327
#     http://rabexc.org/posts/certificates-not-working-java#comment-4099504075
#     https://salsa.debian.org/java-team/ca-certificates-java/blob/3e51a84e9104823319abeb31f880580e46f45a98/debian/jks-keystore.hook.in
#     https://git.alpinelinux.org/aports/tree/community/java-cacerts/APKBUILD?id=761af65f38b4570093461e6546dcf6b179d2b624#n29
	{ \
		echo '#!/usr/bin/env bash'; \
		echo 'set -Eeuo pipefail'; \
		echo 'trust extract --overwrite --format=java-cacerts --filter=ca-anchors --purpose=server-auth "$JAVA_HOME/lib/security/cacerts"'; \
	} > /etc/ca-certificates/update.d/docker-openjdk; \
	chmod +x /etc/ca-certificates/update.d/docker-openjdk; \
	/etc/ca-certificates/update.d/docker-openjdk; \
	\
# https://github.com/docker-library/openjdk/issues/331#issuecomment-498834472
	find "$JAVA_HOME/lib" -name '*.so' -exec dirname '{}' ';' | sort -u > /etc/ld.so.conf.d/docker-openjdk.conf; \
	ldconfig; \
	\
# https://github.com/docker-library/openjdk/issues/212#issuecomment-420979840
# https://openjdk.java.net/jeps/341
	java -Xshare:dump; \
	\
# basic smoke test
	fileEncoding="$(echo 'System.out.println(System.getProperty("file.encoding"))' | jshell -s -)"; [ "$fileEncoding" = 'UTF-8' ]; rm -rf ~/.java; \
	javac --version; \
	java --version

RUN mkdir -p /opt/cruise-control /opt/cruise-control/cruise-control-ui
COPY --from=build /cruise-control/cruise-control/build/libs/cruise-control.jar /opt/cruise-control/cruise-control/build/libs/cruise-control.jar
COPY --from=build /cruise-control/config /opt/cruise-control/config
COPY --from=build /cruise-control/kafka-cruise-control-start.sh /opt/cruise-control/
COPY --from=build /cruise-control/cruise-control/build/dependant-libs /opt/cruise-control/cruise-control/build/dependant-libs
COPY docker/opt/cruise-control /opt/cruise-control/
COPY --from=ui /src/cruise-control-ui/dist /opt/cruise-control/cruise-control-ui/dist
RUN echo "local,localhost,/kafkacruisecontrol" > /opt/cruise-control/cruise-control-ui/dist/static/config.csv

EXPOSE 8090
CMD [ "/opt/cruise-control/start.sh" ]
