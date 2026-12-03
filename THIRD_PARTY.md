# Abhängigkeiten und Lizenzen

Vorläufige Übersicht der unmittelbar vorgesehenen Komponenten. Für die
Auslieferung müssen die tatsächlich installierten Versionen, weitere
indirekte Abhängigkeiten und die mitzuliefernden Lizenzhinweise anhand des
gebauten Images bzw. der Zielinstallation vervollständigt werden.

| Komponente | Verwendung | Ausgangspunkt für Lizenzprüfung |
| --- | --- | --- |
| Python | Laufzeit | [Python Software Foundation License und enthaltene Komponenten](https://docs.python.org/3/license.html) |
| setuptools | Python-Build-Backend | [MIT-Lizenz](https://github.com/pypa/setuptools/blob/main/LICENSE) |
| pip | Installation der Python-Abhängigkeiten | [MIT-Lizenz und Hinweise](https://github.com/pypa/pip/blob/main/LICENSE.txt) |
| Docker Engine / Compose | Containerbau und -betrieb | [Moby-Lizenz](https://github.com/moby/moby/blob/master/LICENSE) und [Compose-Lizenz](https://github.com/docker/compose/blob/main/LICENSE) (Apache-2.0) |
| GDAL/OGR | Geometrieprüfung und -transformation | [GDAL-Lizenz](https://gdal.org/en/stable/license.html); die Bedingungen der jeweiligen Binärabhängigkeiten sind zusätzlich zu prüfen |
| inflate64 | Lesen des INKAR-Deflate64-Archivs | [LGPL-2.1-or-later und separater zlib-Lizenzhinweis des Projekts](https://inflate64.readthedocs.io/en/latest/license_notice.html); Paketmetadaten auf [PyPI](https://pypi.org/project/inflate64/) |
| Psycopg 3 | PostgreSQL-Verbindung | [GNU Lesser General Public License, Version 3](https://github.com/psycopg/psycopg/blob/master/LICENSE.txt); den tatsächlich enthaltenen Paketstand und seine Hinweise prüfen |
| openpyxl | Optionaler lesender INKAR-Metadatenkatalog | [Projektangaben: MIT/Expat](https://openpyxl.readthedocs.io/en/stable/) |
| defusedxml | Optionaler XML-Schutz für die Metadatenverarbeitung | [Projektlizenz](https://github.com/tiran/defusedxml/blob/main/LICENSE) |
| PostgreSQL | Datenbank, getrennt vom Importservice | [PostgreSQL-Lizenz](https://www.postgresql.org/about/licence/) |
| PostGIS | Räumliche Datenbankerweiterung | [PostGIS-Projektangaben zur GPL](https://postgis.net/documentation/faq/gpl-license/) |

Für die optionale Ergänzung fehlender Gemeinden: Verwaltungsgebiete 1:250 000
(VG250-EW), Gebietsstand 31.12.2023, © GeoBasis-DE / BKG 2023,
[Quelle](https://daten.gdz.bkg.bund.de/produkte/vg/vg250-ew_ebenen_1231/2023/vg250-ew_12-31.utm32s.gpkg.ebenen.zip),
[Datenlizenz Deutschland – Namensnennung – Version 2.0](https://www.govdata.de/dl-de/by-2-0).
Die Geometrien werden ausgewählt und nach EPSG:4326 transformiert.

## Offene Lizenz- und Lieferpunkte

- Das am 2. Dezember aus Quellstand `ebec7c3` gebaute Compose-Testimage wurde
  erneut inventarisiert. Der [maschinenlesbare Paketstand](docs/reports/image-license-inventory-20261202.json)
  nennt 206 Debian-Pakete und 11 Python-Pakete; für alle Debian-Pakete wurde
  eine `copyright`-Datei im Image gefunden. Ein künftiger Build kann abweichen;
  das Vorhandensein der Hinweise ersetzt keine Prüfung der jeweiligen Bedingungen.
- Das Dockerfile nimmt diese vorläufige Übersicht unter
  `/usr/share/doc/mosidi-importservice/THIRD_PARTY.md` in neu gebaute Images
  auf. Dies wurde am 2. Dezember in einem isoliert gebauten Testimage aus
  Quellstand `a40c8e5` anhand der Dateiprüfsumme bestätigt. Frühere Images
  enthielten die Übersicht nicht. Das Dockerfile kopiert außerdem die
  Apache-2.0-Lizenz des Importservice nach
  `/usr/share/doc/mosidi-importservice/LICENSE-APACHE-2.0`; diese Ergänzung
  wurde am 3. Dezember in einem isoliert gebauten Testimage per Prüfsumme geprüft.
  Für das konkrete Lieferpaket ist weiterhin
  festzulegen und zu prüfen, wie die vollständigen Hinweise und Lizenztexte
  mit Image beziehungsweise Übergabe bereitgestellt werden.
- Das Dockerfile installiert GDAL und Psycopg als Debian-Pakete. `openpyxl`
  und `defusedxml` sind optionale Python-Abhängigkeiten; ihre Aufführung hier
  belegt nicht, dass sie im gebauten Container enthalten sind. Maßgeblich ist
  das Inventar des tatsächlich auszuliefernden Images.
- Ein am 27. November 2026 auf Linux aus dem Quellstand `e49e564`
  aufgebautes Prüf-Image enthielt unter anderem GDAL 3.6.2, Psycopg 3.1.7,
  `inflate64` 1.0.4 und NumPy 1.24.2. Das Image wurde nach der Inventur
  entfernt. Für alle 206 erfassten Debian-Pakete war jeweils eine
  `copyright`-Datei im Image vorhanden; das Vorhandensein ersetzt nicht die
  inhaltliche Prüfung der Lizenz- und Weitergabebedingungen. Die vollständige
  Paketliste liegt im lokalen Übergabebereich. Das ist eine punktuelle
  Bestandsaufnahme: Da Basis-Image und Abhängigkeiten nicht vollständig auf
  unveränderliche Versionen festgelegt sind, kann ein späterer Build andere
  Pakete enthalten und muss erneut inventarisiert werden.
- Das am 2. Dezember gebaute und nach dem Test entfernte Image
  `sha256:df0069f79e0f4f059836aaff9ca6d35cd4b9d53768cec371c56510c7e0bdb697`
  enthielt unter anderem GDAL 3.6.2, Psycopg 3.1.7, `inflate64` 1.0.4 und
  NumPy 1.24.2. Für alle 206 erfassten Debian-Pakete war eine
  `copyright`-Datei vorhanden; die installierten Lizenzhinweise wurden als
  separates Archiv gesichert. Das Vorhandensein und die Sicherung ersetzen
  keine Prüfung aller Weitergabebedingungen, insbesondere nicht der
  Bibliotheksquellen und des zlib-Hinweises für `inflate64`. Ein späterer
  Build kann andere Abhängigkeiten enthalten und benötigt eine eigene Inventur.
- Für die im Testimage erfasste Version `inflate64 1.0.4` liegen das
  unveränderte PyPI-Quellarchiv und die darin enthaltenen Texte `COPYING` und
  `docs/LICENSES.txt` unter `third_party/inflate64-1.0.4/`. Das Dockerfile
  sieht vor, sie unter `/usr/share/doc/mosidi-importservice/inflate64-1.0.4/`
  in neu gebaute Images aufzunehmen. Die SHA-256-Prüfsumme des Archivs
  `b398c686960c029777afc0ed281a86f66adb956cfc3fbf6667cc6453f7b407ce`
  stimmt mit der [Veröffentlichung auf PyPI](https://pypi.org/project/inflate64/1.0.4/)
  überein; `source-evidence.json` enthält die Prüfsummen aller drei Dateien.
  Der Nachweis gilt nur für die genannte Version und ersetzt weder die Prüfung
  aller Weitergabebedingungen noch die Inventur eines später gebauten Images.
- `inflate64` ist in `pyproject.toml` auf `1.0.4` festgelegt und für den
  Container-Build vorgesehen. Die HOME-QGIS-Python-Laufzeit wurde lokal mit
  `inflate64 1.0.4`, `psycopg 3.3.6` und `GDAL 3.13.3` gelesen. Das sind
  punktuelle HOME-Teststände; für die Auslieferung sind die tatsächlich im
  jeweiligen Image enthaltenen Versionen und Abhängigkeiten maßgeblich.
- Die Projekt-Lizenznotiz von `inflate64` nennt LGPL 2.1 oder später und
  modifizierte zlib-Quellen mit einem eigenen zlib-Lizenzhinweis. Bei
  tatsächlicher Weitergabe der Bibliothek/des Images sind die passende
  LGPL-Fassung, Copyright- und Lizenzhinweise sowie der zlib-Hinweis zu
  erhalten und die einschlägigen Bedingungen für die Bibliothek und etwaige
  Änderungen zu prüfen. Für das konkrete Image ist die passende
  Erfüllungsvariante nach LGPL-2.1 §6 zu bestimmen (u. a. Bibliotheksquellcode
  samt Änderungen und nötigenfalls dem Werk, das die Library nutzt, ein
  geeigneter gemeinsamer Bibliotheksmechanismus oder ein mindestens drei Jahre
  gültiges schriftliches Angebot). Lizenztext und Hinweise sowie die Rechte der
  Empfänger, das Werk für eigenen Gebrauch zu ändern und Änderungen an der
  Library rückzuentwickeln, um sie zu debuggen, sind zu wahren. Der zlib-Hinweis
  darf insbesondere in Source-Weitergaben nicht entfernt oder verändert werden.
  Keine pauschale Aussage zur Lizenzkompatibilität oder zur Wirkung auf das
  Gesamtwerk ableiten.
- Der neu entwickelte Importservice steht unter der
  [Apache License 2.0](LICENSE-APACHE-2.0). Die Lizenz erfasst keine
  Drittkomponenten und ersetzt nicht deren jeweilige Lizenzbedingungen.
- Das Ausgangsrepository `MOSIDI-ORG/import-pipeline` enthält eine
  GPL-3.0-Lizenzdatei (`LICENSE`), die im Quellrepository erhalten bleibt.
  Gemäß der getroffenen Absprache steht der neu entwickelte Importservice
  gesondert unter Apache-2.0. Der Ausgangscommit `31ce128` enthielt
  `.gitignore`, `LICENSE` und `README.md`, aber keine Programmmodule. Die
  Module unter `src/mosidi_importservice/` gehören zum neu entwickelten
  Importservice.
- Diese Übersicht bleibt vorläufig, bis die tatsächlichen Image- und
  Zielinstallationsstände, indirekten Abhängigkeiten sowie mitzuliefernden
  Lizenztexte und Hinweise festgestellt und erfasst sind. Das Debian-Image
  bringt weitere Pakete mit eigenen Lizenzen mit.
