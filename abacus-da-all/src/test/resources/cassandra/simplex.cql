-- Run once in a fresh, disposable Cassandra 5 instance. Both driver suites modify these tables.
CREATE KEYSPACE simplex WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
USE simplex;

CREATE TYPE fullname (firstname text, lastname text);
CREATE TYPE address (street text, city text, zipcode int);

CREATE TABLE users (
    id uuid PRIMARY KEY,
    name frozen<fullname>,
    addresses map<text, frozen<address>>,
    somedate varchar,
    last_update_time time,
    created_time timestamp,
    bytes list<tinyint>,
    shorts set<smallint>
);

CREATE TABLE songs (
    id uuid PRIMARY KEY,
    title text,
    album text,
    artist text,
    tags set<text>,
    data blob
);

CREATE TABLE playlists (
    id uuid,
    title text,
    album text,
    artist text,
    song_id uuid,
    PRIMARY KEY (id, title, album, artist)
);
