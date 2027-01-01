FROM ubuntu:20.04

ENV DEBIAN_FRONTEND=noninteractive

ADD . /
WORKDIR /
CMD ["/bin/bash", "run.sh"]

EXPOSE 9900
