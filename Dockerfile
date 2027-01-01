FROM ubuntu:20.04

ENV DEBIAN_FRONTEND=noninteractive

ADD . /
WORKDIR /
chmod +x run.sh
chmod +x main
CMD ["/bin/bash", "run.sh"]

EXPOSE 9900
