FROM eclipse-temurin:21-jre
WORKDIR /srv
COPY target/bethere-mock-channel-0.1.0-SNAPSHOT.jar /srv/channel.jar
ENTRYPOINT ["java","-jar","/srv/channel.jar"]
