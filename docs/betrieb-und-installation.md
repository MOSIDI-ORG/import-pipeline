# Betrieb und Installation

Diese Anleitung beschreibt den nachweislich vorhandenen Containerweg und die isolierte Demo. Sie ist keine Freigabe für einen Import in ein Kundensystem. Die Demo wurde am 27. November 2026 auf Linux mit Docker Engine 29.3.1 und Compose 5.1.1 erfolgreich ausgeführt. Die Projekt-Compose-Datei wurde zusätzlich mit einem eigens erzeugten Overlay und synthetischen Daten getestet. Am 2. Dezember wurde ein Testimage aus Quellstand `a40c8e5` gebaut; der Archiveingang verarbeitete darin ein künstliches ZIP mit drei Datensätzen. Diese Prüfungen belegen weder einen Produktivimport noch die Abnahme.

## Voraussetzungen

- Für die synthetische Demo: Docker Engine mit Docker Compose sowie ausreichend freier Arbeitsspeicher und Plattenplatz. Der erste Lauf baut das Image und lädt Images/Pakete.
- Für lokale Python-Entwicklung: Python 3.11 oder neuer; für GML/WFS-Geometrieverarbeitung GDAL/OGR. Optionale Paketabhängigkeiten stehen in `pyproject.toml` unter `gml`, `postgres` und `metadata`.
- Für die Root-Compose-Konfiguration: Docker/Compose und eine geschützte Umgebungsdatei mit Datenbankverbindung. Keine Passwörter oder sonstigen Zugangswerte in Beispiele, Shell-Historie, Berichte oder Versionskontrolle schreiben.

## Synthetische Demo

Die Demo unter `demo/` nutzt eine eigene flüchtige PostGIS-Datenbank sowie synthetische Regional-CSV- und WFS-Daten. Sie prüft zwei Gemeindezeilen und zwei WFS-Flächen, Wiederholung ohne Änderung sowie den Erhalt eines fremden Testwerts. Das interne Netzwerk veröffentlicht keinen Host-Port; Datenbankdaten liegen nur temporär vor und werden beim Stoppen verworfen. Die Demo enthält keine Kundendaten und belegt weder vollständigen INKAR-/WFS-Umfang noch Zielsystemintegration.

Im Projektwurzelverzeichnis beispielsweise unter Linux ausführen:

```sh
export COMPOSE_PROJECT_NAME="mosidi-demo-$(date +%Y%m%d%H%M%S)"
docker compose -f demo/compose.yaml up --build --abort-on-container-exit --exit-code-from demo
docker compose -f demo/compose.yaml down
```

Für jeden Lauf einen eindeutigen Projektnamen verwenden. Nach erfolgreicher Prüfung zeigt die Demo die Änderungszähler und `DEMO ERFOLGREICH` an; bei Fehler liefert der Lauf einen Exitcode ungleich null. `down` entfernt Ressourcen des angegebenen Compose-Projekts. Die Demo verwendet für ihre ausschließlich synthetische, isolierte Datenbank eine passwortlose Verbindung; diese Einstellung darf nicht auf andere Umgebungen übertragen werden. Compose setzt für Demo-Datenbank und Importer je höchstens einen CPU-Kern und 128 Prozesse sowie Speichergrenzen von 768 MiB bzw. 512 MiB.

## Root-Compose: Verzeichnisse und Eingaben

`Dockerfile` baut den Importer für Python 3 und startet standardmäßig `mosidi-wfs --help`. Der Container läuft als UID/GID 10001, mit `/data/work` als Arbeitsverzeichnis. `compose.yaml` verlangt vier vorher konfigurierte Werte:

| Variable | Zweck im Container | Einbindung |
| --- | --- | --- |
| `MOSIDI_ENV_FILE` | geschützte Laufzeit- und Datenbankvariablen | Compose liest die Datei für die Dienste ein; der Pfad muss gesetzt sein. |
| `MOSIDI_CONFIG_DIR` | Quell- und Zuordnungskonfigurationen | Host-Verzeichnis wird schreibgeschützt nach `/data/config` eingebunden. |
| `MOSIDI_INPUT_DIR` | bereitgestellte CSV-/Stage-Eingaben | Host-Verzeichnis wird schreibgeschützt nach `/data/input` eingebunden. |
| `MOSIDI_WORK_DIR` | Stages und vom jeweiligen Kommando angeforderte Berichte | Host-Verzeichnis wird nach `/data/work` eingebunden und muss für UID 10001 beschreibbar sein. |

Die Host-Verzeichnisse müssen bereits existieren; Compose ist mit `create_host_path: false` konfiguriert. Eingaben und Konfiguration sind im Container schreibgeschützt. Berichts- und Stagepfade werden durch die Argumente des jeweiligen CLI-Kommandos bestimmt; Compose legt nicht automatisch einen Bericht an. Beispiele in `examples/` zeigen Platzhalter und Parameter, nicht durchweg eigenständig vom CLI eingelesene Konfigurationsdateien. Insbesondere weist `examples/inkar_bulk.example.json` darauf hin, dass es nur Parameter veranschaulicht und nicht als Konfigurationsdatei geladen wird. Beispielpfade sind an die tatsächlichen Mounts und den gewählten Lauf anzupassen.

Für Datenbankzugriffe benötigt der Importer `MOSIDI_DATABASE_DSN`, beispielsweise aus der Umgebungsdatei. Zugangsdaten nicht als Kommandozeilenargument übergeben. Die Compose-Datei setzt `POSTGRES_PASSWORD` beim Importer ausdrücklich leer; der DSN kann dennoch eigene Zugangsdaten enthalten. Für die tatsächliche Umgebung sind getrennte, minimal berechtigte Datenbankkonten zu prüfen.

Das optionale Profil `local-db` definiert einen PostGIS-Dienst mit benanntem persistentem Volume. Es veröffentlicht keinen Host-Port. Ein neu angelegtes Volume stellt PostGIS bereit, aber nicht das bestehende MOSIDI-Schema. Die Compose-Datei startet keinen zusätzlichen Testwächter. Vor einem Import in eine vorhandene Zielumgebung sind Konfiguration, Ressourcen und Zugriffsrechte zu prüfen.

## WFS und INKAR gemeinsam starten

Der reguläre Einstieg verarbeitet eine WFS-Konfiguration und eine bereits
vorbereitete INKAR-Ziel-Stage in einem Lauf und schreibt einen gemeinsamen
Bericht. Ein isolierter Compose-Volltest mit SolarAtlas, INKAR sowie der
ergänzten Geometrie- und Katalogpflege ist im Prüfbericht dokumentiert. Der
nachfolgende Aufruf ist zunächst für ein eigenes Testziel gedacht; die
Installation in der Kundenzielumgebung wurde nicht durch diesen Test belegt.

1. Die Eingaben und Konfigurationen in die oben beschriebenen Verzeichnisse
   legen. `examples/wfs_solar.run.example.json` zeigt den vereinbarten
   Energieportal-Layer und verwendet `wfs_solar.example.json` als Mapping.
   Beide Dateien gehören in das Konfigurationsverzeichnis. Der `stage_path`
   muss auf einen neuen Pfad unter `/data/work` zeigen; `{run_id}` erzeugt für
   jeden Lauf einen eigenen Namen.
2. Die INKAR-Ziel-Stage mit Abschlussmarkierung bereitstellen. Die rohe
   INKAR-ZIP-Datei kann mit `mosidi-inkar-bulk stage-archive` eingelesen und
   anschließend mit `mosidi-inkar-bulk map` in die Ziel-Stage abgebildet werden.
   Archivmitglied und Indikatorfelder müssen zur Eingabe passen. Die Prüfsumme
   aus dem Mappingbericht und die gewählten Felder in einer INKAR-Konfiguration
   wie `examples/inkar_combined.run.example.json` eintragen. Gemäß dem Gespräch
   vom 3. Dezember werden Reihen mit unterschiedlichen Kürzeln getrennt geführt;
   eine Zuordnung zu den alten Indikatoren ist nicht erforderlich. Mit
   `replace_source_scope: true` wird der bisherige INKAR-Bestand vollständig
   ersetzt. Für die Ergänzung fehlender Gemeinden kann der Pfad zur geprüften
   BKG-Datei über `bkg_geopackage_path` angegeben werden. Dazu das amtliche
   [VG250-EW-Archiv für den Gebietsstand 2023](https://daten.gdz.bkg.bund.de/produkte/vg/vg250-ew_ebenen_1231/2023/vg250-ew_12-31.utm32s.gpkg.ebenen.zip)
   herunterladen und die enthaltene Datei `DE_VG250.gpkg` als
   `bkg_vg250_ew_2023.gpkg` in das Eingabeverzeichnis legen. Die Bedingungen
   und der Quellenhinweis stehen in `THIRD_PARTY.md`.
3. Die eigenen Tabellen des Importers einmal im vorgesehenen Testziel mit
   `mosidi-import provision` anlegen. Das vorhandene MOSIDI-Zielschema wird
   damit nicht angelegt und muss bereits vorhanden sein. Für den eigentlichen
   Lauf beispielsweise im Projektverzeichnis ausführen:

   ```sh
   docker compose run --rm --no-deps \
     --entrypoint /opt/mosidi-venv/bin/mosidi-import importer run \
     --wfs-config /data/config/wfs_solar.run.example.json \
     --inkar-config /data/config/inkar.json \
     --report /data/work/bericht-{run_id}.json
   ```

   Für die einmalige Einrichtung entsprechend `run ... importer provision`
   mit demselben `--entrypoint` verwenden. Der PostGIS-Dienst muss erreichbar
   sein; `--no-deps` startet ihn nicht automatisch.
4. Den erzeugten Bericht je Quelle auswerten. WFS und INKAR werden getrennt
   transaktional verarbeitet; ein Fehler einer Quelle kann einen Teilabschluss
   hinterlassen. Vor einem Wiederholungslauf den Bericht und bei unklarem
   Ergebnis den tatsächlichen Datenbankzustand prüfen. Nicht referenzierte
   Gebietsschlüssel werden standardmäßig abgelehnt; ein ausdrückliches
   `retain_with_warning` mit Schlüsselliste ist eine dokumentierte Testoption,
   keine fachliche Entscheidung über die fehlenden Geometrien.

Der Combined- und Archivlauf synchronisiert standardmäßig den INKAR-Eintrag
in `table_metadata` aus der geprüften Stage: Indikator, Gemeindeebene,
Publisher, quellbezogene ID und kleinster/größter Zeitbezug. Bei
`replace_source_scope: true` werden veraltete, eindeutig INKAR-eigene
Indikatorzeilen entfernt. `source_granularities` wird in derselben
Importtransaktion aktualisiert. Fremdpublisher oder unklassifizierte
INKAR-Metadaten an betroffenen Identitäten führen zum Abbruch. Die optionale
`metadata_rows`-Schnittstelle für ältere Aufrufer bleibt bestehen; explizite
Zeilen und der automatische Katalogabgleich dürfen nicht zugleich aktiviert
werden.

Vor einem größeren Lauf ist ausreichender Speicher auf dem **Datenbankserver**
zu prüfen. Die lokale Prüfung des Importers allein kann freien Speicher eines
entfernten PostgreSQL-Servers nicht feststellen.

## Wiederholte Ausführung

Die Quellen können einzeln durch einen vorhandenen Scheduler oder Cron gestartet
werden. Der WFS-Lauf kann eine eigene `--wfs-config` verwenden, der INKAR-Lauf
eine eigene `--inkar-config`; mehrere Quellen können weiterhin gemeinsam laufen.
Der Ausfall eines separat geplanten INKAR-Laufs verhindert keinen WFS-Lauf.

Für die Vorbereitung eines INKAR-Jahresarchivs zeigt
`examples/inkar_archive.run.example.json` die Konfiguration. Die Datei enthält
eine überprüfte öffentliche Adresse für die Ausgabe 2025 und die für die
getrennte Führung verwendeten Indikatorfelder `Bereich`, `Kuerzel` und
`Indikator`. Sie ist an den verfügbaren Datenstand und die Eingabepfade
anzupassen und als `inkar-archive.json` im Konfigurationsverzeichnis
bereitzustellen. Der Mapper unterstützt den Raumbezug `Gemeinden` für das Ziel
`Gemeindeebene`.
Die Adresse benennt ein bestimmtes Jahr; bei einer neuen Ausgabe muss sie
aktualisiert werden. Das Beispiel aktiviert den quellenspezifischen
Katalogabgleich. Der gemeinsame Volltest mit BKG-Ergänzung ist im Prüfbericht
dokumentiert; der Zielbetrieb wird davon getrennt geprüft.

`sh examples/run-inkar.sh` ruft das Archiv ab, erzeugt Roh- und Zielstufe und
startet danach den INKAR-Import mit der aus dem Mapping erzeugten Konfiguration.
Der Vorbereitungsbericht und bei erfolgreicher Vorbereitung der Importbericht
liegen anschließend im Arbeitsverzeichnis. Ein Fehler der Vorbereitung beendet
den INKAR-Ablauf vor dem Datenbankzugriff. Die vom bestehenden Vorbereitungscode
verlangten lokalen Reserven betragen derzeit 12 GiB auf dem System- und 25 GiB
auf den genutzten Arbeitslaufwerken; der freie Speicher eines entfernten
Datenbankservers ist davon unabhängig zu prüfen.

Für Scheduler-Aufrufe müssen die vier Compose-Pfadvariablen auch in der
Scheduler-Umgebung gesetzt und die erforderlichen Docker- und Dateirechte
vorhanden sein. Als Vorlage für unterschiedliche Rhythmen dienen beispielsweise
die folgenden Crontab-Zeilen; die Pfade sind an die Zielumgebung anzupassen:

```cron
MOSIDI_ENV_FILE=/etc/mosidi/import.env
MOSIDI_CONFIG_DIR=/srv/mosidi/config
MOSIDI_INPUT_DIR=/srv/mosidi/input
MOSIDI_WORK_DIR=/srv/mosidi/work
0 2 * * 1 cd /opt/mosidi-import && /usr/bin/docker compose run --rm --no-deps --entrypoint /opt/mosidi-venv/bin/mosidi-import importer run --wfs-config /data/config/wfs_solar_berlin.run.example.json --boris-config /data/config/boris.run.example.json --report /data/work/wfs-{run_id}.json
0 3 1 * * cd /opt/mosidi-import && /bin/sh examples/run-inkar.sh
```

Dies ist eine Vorlage, kein eingerichteter Zeitplan. Zeitpunkt und Zeitzone
legt der Betreiber je Quelle fest. Jede WFS-Ausführung ruft die Quelle erneut
ab. Der INKAR-Lauf lädt die konfigurierte Archivdatei erneut und erzeugt für
jeden Lauf eigene Zwischenstände; die Erkennung einer neu erschienenen
Jahresversion ist nicht automatisch angebunden.

## Laufpfade und Reports

- Quell-/Mappingbeispiele liegen in `examples/`; sie müssen auf bestätigte Quelle, Schlüssel, Felder, Filter und Zielmodell abgestimmt werden.
- Eingabe- und Stage-Dateien liegen im jeweiligen, schreibgeschützt eingebundenen Eingabeverzeichnis bzw. unter dem durch das Kommando gewählten Stagepfad.
- Berichte und neu erzeugte Arbeits-Stages gehören in das Arbeitsverzeichnis. Berichte enthalten Zähler und Fehlerstatus; bei getrennten Quellentransaktionen kann ein Teilabschluss vorliegen. Vor Wiederholung nach einem Berichts- oder Verbindungsfehler zunächst den tatsächlichen Datenbankzustand prüfen.
- Für WFS-Beispiele verlangt die Konfiguration einen Stagepfad; für Regional-CSV-Beispiele sind Quellpfad, ZIP-Mitglied und Mappingparameter gezeigt. Siehe `examples/wfs_brandenburg_geometry.run.example.json`, `examples/regional_population.example.json` und `examples/inkar_bulk.example.json`.

## Vor einem Betrieb im Kundenziel noch erforderlich

Vor dem Einsatz sind die Konfiguration der vereinbarten Quellen und Layer, das tatsächliche Zielschema, Rechte und Netzwerkweg, ausreichende Ressourcen und Speicher sowie Import-/Rollback- und Wiederanlaufverhalten für das Ziel zu prüfen. Danach müssen Build, Abhängigkeiten/Lizenzen, Schemainitialisierung und Betriebsverfahren in der vereinbarten Umgebung geprüft werden. Der Auftragnehmer weist den End-to-End-Lauf in eigener Umgebung nach; der Auftraggeber prüft nach der Übergabe separat in seiner Umgebung. Die vorhandenen Nachweise und ihre Grenzen stehen im [Prüfbericht](pruefbericht.md).

## Verwendete Repo-Fundstellen

`Dockerfile`, `compose.yaml`, `demo/compose.yaml`, `demo/README.md`, `README.md`, `pyproject.toml` und die genannten Beispiele sind die Grundlage dieser Anleitung. Änderungen an diesen Dateien können die hier beschriebenen Abläufe und Pfade verändern.
