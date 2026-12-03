# MOSIDI-Importservice

Der Importservice liest WFS- und CSV-Daten, prüft und transformiert sie und übernimmt sie quellenweise nach PostgreSQL/PostGIS. Er wird als Docker-Service betrieben und schreibt nach jedem Lauf einen JSON-Bericht.

## Aktueller Stand

Der gemeinsame Compose-Einstieg kann konfigurierte WFS- und CSV-Quellen, eine vorbereitete INKAR-Ziel-Stage sowie den Bodenrichtwert-Datensatz verarbeiten. Ein isolierter [gemeinsamer Volltest](docs/reports/combined-full-inkar-solar-bkg-20261203.json) mit 33.547.606 INKAR-Werten und frischem SolarAtlas-WFS ist bestanden; dabei wurden die 32 fehlenden Gemeindegeometrien aus dem amtlichen BKG-Gebietsstand 2023 ergänzt. Das INKAR-Mapping unterscheidet Reihen anhand von Bereich, Kürzel und Indikatorbezeichnung. Der vollständige Austausch der bisherigen INKAR-Quelle und der Erhalt eines Fremddatensatzes wurden im Volltest geprüft.

Ein [gemeinsamer Test](docs/reports/combined-boris-inkar-csv-sample-20261203.json) mit dem vollständigen Bodenrichtwert-WFS und einer 20-Zeilen-INKAR-CSV-Stichprobe bestand in einer isolierten Datenbank. Die Gemeindegeometrien dieser Stichprobe waren synthetisch.

Für Brandenburg `app:gem` werden fehlende Gemeindegeometrien in `public."Gemeindeebene"` ergänzt. Bereits vorhandene gemeinsame Geometrien bleiben erhalten; Änderungen einer vorhandenen Fläche werden derzeit nicht übernommen. Ein anderer WFS-Layer benötigt eine passende Konfiguration und ein geprüftes Mapping.

Die Gesprächsbeispiele konfigurieren je einen Datensatz für Bodenrichtwerte Brandenburg, das Energieportal und die GDI Berlin. Die Bodenrichtwerte werden aus Sachwerten und zugehörigen Flächen zusammengeführt. Ein [vollständiger Liveimport](docs/reports/boris-live-full-20261203.json) mit 113.293 Werten und Flächen, Datenbankrücklesung und unveränderter Wiederholung bestand in einer isolierten Testdatenbank. `examples/regional_statistics.run.example.json` enthält verwendbare Profile für zwei der vorliegenden Statistikdateien. Die dritte Datei `71327-Z-02` ist darin ausdrücklich als noch nicht bereit gekennzeichnet: Nicht alle ihrer Gebietsschlüssel lassen sich den gelieferten Zielgeometrien eindeutig zuordnen.

## Voraussetzungen

- Docker Engine und Docker Compose, Netzwerkzugang zu den konfigurierten Quellen sowie eine erreichbare PostgreSQL-/PostGIS-Datenbank mit dem vorhandenen MOSIDI-Zielschema.
- Ausreichend freier Speicher auf dem Datenbankserver und im Arbeitsverzeichnis. Die lokale Prüfung des Importers kann den freien Platz eines entfernten Datenbankservers nicht feststellen.
- Ein geschützt verwalteter `MOSIDI_DATABASE_DSN`, die Quellkonfigurationen und die vollständig vorbereiteten INKAR-Eingaben. Zugangsdaten gehören nicht ins Repository oder in Berichte.

`compose.yaml` bindet ein Konfigurations- und Eingabeverzeichnis schreibgeschützt sowie ein beschreibbares Arbeitsverzeichnis ein. `MOSIDI_ENV_FILE`, `MOSIDI_CONFIG_DIR`, `MOSIDI_INPUT_DIR` und `MOSIDI_WORK_DIR` müssen vor dem Start gesetzt sein. Das optionale Profil `local-db` erzeugt eine eigene PostGIS-Datenbank, aber nicht das bestehende MOSIDI-Schema.

## Manueller Start

Vor dem ersten Import werden die importereigenen Tabellen einmal mit `mosidi-import provision` im vorgesehenen Ziel angelegt. Das MOSIDI-Zielschema muss bereits vorhanden sein. Für den eigentlichen Lauf zum Beispiel:

```sh
docker compose run --rm --no-deps \
  --entrypoint /opt/mosidi-venv/bin/mosidi-import importer run \
  --wfs-config /data/config/wfs_solar_berlin.run.example.json \
  --boris-config /data/config/boris.run.example.json \
  --csv-config /data/config/regional_statistics.run.example.json \
  --inkar-config /data/config/inkar.json \
  --report /data/work/bericht-{run_id}.json
```

Für das einmalige Provisionieren denselben Einstieg mit `importer provision` verwenden. Der PostGIS-Dienst muss bereits erreichbar sein; `--no-deps` startet ihn nicht. Die benötigten Beispiel- und Mappingdateien aus `examples/` sind dafür in das Konfigurationsverzeichnis zu kopieren, die ZIP-Eingaben in das Eingabeverzeichnis zu legen und `inkar.json` anhand des vorbereiteten INKAR-Eingangs zu erzeugen. Jeder der vier Konfigurationsparameter kann für einen getrennten Quellenlauf weggelassen werden. Die Beispiele sind vor einem Betrieb mit dem verfügbaren Datenbestand und dem Zielschema zu prüfen.

Der INKAR-Ablauf kann das konfigurierte Jahresarchiv abrufen und daraus die vorbereitete Stage und eine Konfiguration mit ihrer Prüfsumme erzeugen. `examples/inkar_archive.run.example.json` und `examples/run-inkar.sh` zeigen den Ablauf. Reihen mit gleicher Bezeichnung und unterschiedlichen Kürzeln werden dabei getrennt geführt; bei einer neuen Jahresausgabe ist die Archivadresse anzupassen.

In der INKAR-Konfiguration aktiviert `replace_source_scope: true` den vereinbarten Austausch der gesamten bisherigen Quelle `INKAR`. Der aktuell konfigurierte Import umfasst Gemeinden; frühere INKAR-Werte auf Kreis- und Landesebene entfallen dabei. Vorhandene INKAR-eigene `wert_percentile`-Werte werden in derselben Transaktion auf NULL gesetzt; gespeicherte Werte anderer Quellen bleiben erhalten. Teilupdates behalten die bisherige Percentile-Sperre. Für die Ergänzung fehlender Gemeinden kann der Pfad zur geprüften BKG-GeoPackage-Datei über `bkg_geopackage_path` angegeben werden; vorhandene Geometrien werden nicht überschrieben.

## Bericht und Wiederholung

Der Bericht nennt Status, Laufzeit, Warnungen und Änderungen je Quelle. WFS und INKAR laufen in getrennten Transaktionen; eine Quelle kann erfolgreich sein, während eine andere fehlschlägt. Bei einem Verbindungs- oder Berichtsfehler vor der Wiederholung den tatsächlichen Datenbankzustand prüfen. Fehlende Geometrieschlüssel führen standardmäßig zum Abbruch; ein explizites `retain_with_warning` mit Schlüsselliste ist eine Testoption und keine fachliche Entscheidung über diese Geometrien.

WFS und INKAR können über einen vorhandenen Scheduler oder Cron getrennt und in unterschiedlichen Abständen gestartet werden. Ein Zeitplan wird nicht automatisch eingerichtet. Die Beispiele und Voraussetzungen stehen in der Betriebsanleitung.

## Dokumentation

- [Betrieb und Installation](docs/betrieb-und-installation.md)
- [Datenmodell und Erweiterung](docs/datenmodell-und-erweiterung.md)
- [Quellsteckbriefe](docs/quellsteckbriefe.md)
- [Prüfbericht](docs/pruefbericht.md)
- [Einweisung](docs/einweisung.md)
- [Drittkomponenten](THIRD_PARTY.md)

Die ursprüngliche GPL-3.0-Lizenzdatei des Ausgangsrepositorys bleibt im Quellrepository erhalten. Gemäß der getroffenen Absprache steht der neu entwickelte Importservice unter der [Apache License 2.0](LICENSE-APACHE-2.0). Für Drittkomponenten gelten deren jeweilige Lizenzen und Weitergabebedingungen.
