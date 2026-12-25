# Sources and licence

The licences were set on 23 December 2026.

| What | Licence | State |
| --- | --- | --- |
| The programs and texts in this folder | Apache License 2.0, the same as for the code of version 1.0.0 | decided |
| The invented stars, example reports and expected results | Apache License 2.0 | decided |
| The result table and the reports, not in this folder | CC BY-NC 4.0, the same as for the data of version 1.0.0 | decided |
| Texts written by AI models (reports, parts of the programs) | Published under the terms above. The README says that AI made them | decided |
| The detector of version 1.0, folder `detector_1_0` | programs Apache License 2.0, its three JSON files CC BY-NC 4.0, as in version 1.0.0. See the table in `detector_1_0/DATA_AND_WEIGHTS_LICENSE.md` | unchanged, except for the download address of the trained model |

No real measurement of a single star is in this folder. The programs use Python, NumPy, SciPy, Astropy, pandas and pyarrow. They are installed from their own sources and are not copied here.

**Anyone who loads measurements with `fetch/`, builds star files from real data or uses our star cards has to follow the terms of the sources and cite them.** The tables and texts below are copied from the file `DATA_SOURCES.md` of the release, which also names the lists of known stars that we compared. The pages were looked up on 23 December 2026. A "fixed text" is a sentence that the provider wants to see in publications. In the tables "we" means the release, not only this folder.

## Measurements

| Source | What we took | Reference | How to credit |
| --- | --- | --- | --- |
| Gaia DR4 | the first search, brightness over time, properties of the stars | Gaia Collaboration, Prusti et al. 2016, A&A 595, A1, [doi](https://doi.org/10.1051/0004-6361/201629272). Gaia Collaboration 2026, Content and properties, accepted by A&A, [arXiv:2612.06191](https://arxiv.org/abs/2612.06191). Data: [10.57780/esa-da4c46f](https://doi.org/10.57780/esa-da4c46f), registered, but its page did not open | [Gaia DR4 credits](https://gea.esac.esa.int/archive/documentation/GDR4/Miscellaneous/sec_credit_and_citation_instructions/): both papers and a fixed text |
| ASAS-SN Sky Patrol V3 | brightness over time | Shappee et al. 2014, ApJ 788, 48, [doi](https://doi.org/10.1088/0004-637X/788/1/48). Kochanek et al. 2017, PASP 129, 104502, [doi](https://doi.org/10.1088/1538-3873/aa80d9). Shappee et al., Sky Patrol V3, in preparation | [Cite Sky Patrol](https://asassn-v3.ifa.hawaii.edu/docs/citation.html): three papers, release id and serve id, a text about the funding. See the rights note below |
| ZTF | brightness over time, release DR24 | Bellm et al. 2019, PASP 131, 018002, [doi](https://doi.org/10.1088/1538-3873/aaecbe). Masci et al. 2019, PASP 131, 018003, [doi](https://doi.org/10.1088/1538-3873/aae8ac). Data: [10.26131/IRSA598](https://doi.org/10.26131/IRSA598) | [ZTF at IRSA](https://irsa.ipac.caltech.edu/Missions/ztf.html): fixed text. the wording of [release 24](https://irsa.ipac.caltech.edu/data/ZTF/docs/releases/dr24/ztf_release_notes_dr24.pdf) stands below |
| TESS | brightness over time, ready-made light curves of three teams: SPOC, [10.17909/t9-nmc8-f686](https://doi.org/10.17909/t9-nmc8-f686), TESS-SPOC, [10.17909/t9-wpz1-8s54](https://doi.org/10.17909/t9-wpz1-8s54), and QLP, [10.17909/t9-r086-e880](https://doi.org/10.17909/t9-r086-e880) | Ricker et al. 2015, JATIS 1, 014003, [doi](https://doi.org/10.1117/1.JATIS.1.1.014003) | [MAST](https://archive.stsci.edu/publishing/mission-acknowledgements): a model sentence, similar words are fine |
| WISE and NEOWISE | infrared brightness over time | Wright et al. 2010, AJ 140, 1868, [doi](https://doi.org/10.1088/0004-6256/140/6/1868). Mainzer et al. 2011, ApJ 731, 53, [doi](https://doi.org/10.1088/0004-637X/731/1/53). Mainzer et al. 2014, ApJ 792, 30, [doi](https://doi.org/10.1088/0004-637X/792/1/30). Data: [10.26131/IRSA144](https://doi.org/10.26131/IRSA144) | [WISE credits](https://irsa.ipac.caltech.edu/data/WISE/docs/release/All-Sky/expsup/sec1_6b.html): one fixed text for WISE, one for NEOWISE |
| 2MASS | infrared colours | Skrutskie et al. 2006, AJ 131, 1163, [doi](https://doi.org/10.1086/498708). Data: [10.26131/IRSA2](https://doi.org/10.26131/IRSA2) | [2MASS at IRSA](https://irsa.ipac.caltech.edu/Missions/2mass.html): fixed text |

ZTF, WISE, NEOWISE and 2MASS are kept by the archive IRSA, which asks for [a fixed text of its own](https://irsa.ipac.caltech.edu/ack.html).

## Sources of the follow-up checks

On 23 December 2026 we also used these sources. We read whole public files and compared them ourselves, so we told nobody which stars we looked for. Their terms and credit texts were looked up on the pages of the publishers on the same day.

| Source and version | What we used | Address | Reference |
| --- | --- | --- | --- |
| Gaia DR4 epoch radial velocities, tables RvsEpochParametersSingle and RvsEpochParametersDouble | the velocity of a star at each visit, to see whether it moves in the rhythm of the dimming | [ESA files, folder Spectroscopy](https://cdn.gea.esac.esa.int/Gaia/gdr4/Spectroscopy/) | Blomme et al. 2026, [arXiv:2612.04042](https://arxiv.org/abs/2612.04042). Sartoretti et al. 2026, [arXiv:2612.05093](https://arxiv.org/abs/2612.05093). And the two Gaia papers above |
| LAMOST DR11 v2.0, low resolution general catalogue | whether a spectrum of the star exists, with the catalogue values as they are. We did not analyse any spectrum | [LAMOST DR11 v2.0](https://www.lamost.org/dr11/v2.0/), data DOI [10.12149/103169](https://doi.org/10.12149/103169) | [VizieR V/162](https://vizier.cfa.harvard.edu/ftp/cats/5/162/ReadMe) names Luo et al., in preparation. The team asks for its fixed text |
| GALAH DR4, catalogue with one row for each star, `galah_dr4_allstar_240705` | the same | [GALAH DR4 catalogues](https://www.galah-survey.org/dr4/the_catalogues/) | Buder et al. 2025, PASA 42, e051, [doi](https://doi.org/10.1017/pasa.2025.26) |

### Terms of use

- **Gaia:** ESA distributes Gaia data under [CC BY-NC 3.0 IGO](https://www.cosmos.esa.int/web/gaia-users/license). Commercial use needs a permission from ESA, see its [terms](https://www.cosmos.esa.int/web/esdc/terms-and-conditions). The credit is ESA/Gaia/DPAC with the fixed text below. We found no extra rule for the velocities.
- **LAMOST:** the [data policy](https://www.lamost.org/lmusers/cms/article/view?id=1) says that publicly released data may be used freely, but should include the fixed text below. It names no standard licence such as Creative Commons.
- **GALAH:** the page [Cite us](https://www.galah-survey.org/dr4/cite_us) asks for the DR4 paper, for older papers of the survey where they fit, and for the fixed text below. We found no licence for the data on the pages we read. The paper itself is under CC BY 4.0.
- **ASAS-3 and DASCH** (only for `follow_up/old_archives.py`): we found no licence for the data on the pages we read. ASAS asks for a citation, for example Pojmanski 1997, Acta Astronomica 47, 467. DASCH asks for Grindlay et al. 2012, [arXiv:1211.1051](https://arxiv.org/abs/1211.1051), and for its fixed text, which stands in `DATA_SOURCES.md` of the release.

A star counts as the same when both positions are closer than 2.5 arcseconds, so a fast moving star can be missed.

For the other sources that page names no terms beyond the credit, only the rights note for ASAS-SN. Read the page of the source before you pass on its data.

## Rights note for the ASAS-SN measurements

> The brightness measurements marked as ASAS-SN in the data of each star come from ASAS-SN Sky Patrol V3, the All-Sky Automated Survey for Supernovae. We converted them to relative brightness and relative time. All rights in the original measurements remain with the ASAS-SN team. They are not covered by the licence of our own results, and we grant no licence for them. Please cite Shappee et al. (2014), Kochanek et al. (2017) and the Sky Patrol V3 paper (in preparation), and give the release id named in this record. If you are part of the ASAS-SN team and want something changed or removed, please write to us.

"This record" and "write to us" mean the data record of the release. The release id of our download stands in `DATA_SOURCES.md`. `fetch/get_star.py` writes the release id of your own download into `facts.json`.

## Credits in the words of the providers

These sentences are copied from the pages named in the tables above.

- **Gaia:** This work has made use of data from the European Space Agency (ESA) mission Gaia (https://www.cosmos.esa.int/gaia), processed by the Gaia Data Processing and Analysis Consortium (DPAC, https://www.cosmos.esa.int/web/gaia/dpac/consortium). Funding for the DPAC has been provided by national institutions, in particular the institutions participating in the Gaia Multilateral Agreement.
- **ZTF:** Based on observations obtained with the Samuel Oschin Telescope 48-inch and the 60-inch Telescope at the Palomar Observatory as part of the Zwicky Transient Facility project. ZTF is supported by the National Science Foundation under Grants No. AST-1440341 and AST-2034437 and a collaboration including current partners Caltech, IPAC, the Oskar Klein Center at Stockholm University, the University of Maryland, University of California, Berkeley, the University of Wisconsin at Milwaukee, University of Warwick, Ruhr University, Cornell University, Northwestern University and Drexel University. Operations are conducted by COO, IPAC, and UW.
- **TESS:** This paper includes data collected with the TESS mission, obtained from the MAST data archive at the Space Telescope Science Institute (STScI). Funding for US Institutions for the TESS mission is provided by the NASA Explorer Program. STScI is operated by the Association of Universities for Research in Astronomy, Inc., under NASA contract NAS5-26555.
- **WISE:** This publication makes use of data products from the Wide-field Infrared Survey Explorer, which is a joint project of the University of California, Los Angeles, and the Jet Propulsion Laboratory/California Institute of Technology, funded by the National Aeronautics and Space Administration.
- **2MASS:** This publication makes use of data products from the Two Micron All Sky Survey, which is a joint project of the University of Massachusetts and the Infrared Processing and Analysis Center/California Institute of Technology, funded by the National Aeronautics and Space Administration and the National Science Foundation.
- **NEOWISE:** This publication makes use of data products from the Near-Earth Object Wide-field Infrared Survey Explorer (NEOWISE), which is a joint project of the Jet Propulsion Laboratory/California Institute of Technology and the University of California Los Angeles. NEOWISE is funded by the National Aeronautics and Space Administration.
- **The archive IRSA:** This research has made use of the NASA/IPAC Infrared Science Archive, which is funded by the National Aeronautics and Space Administration and operated by the California Institute of Technology.
- **LAMOST:** Guoshoujing Telescope (the Large Sky Area Multi-Object Fiber Spectroscopic Telescope LAMOST) is a National Major Scientific Project built by the Chinese Academy of Sciences. Funding for the project has been provided by the National Development and Reform Commission. LAMOST is operated and managed by the National Astronomical Observatories, Chinese Academy of Sciences.
- **GALAH** (the team's page gives the year 2021 here, the DR4 paper is of 2025): This work made use of the Fourth Data Release of the GALAH Survey (Buder et al. 2021). The GALAH Survey is based on data acquired through the Australian Astronomical Observatory, under programs: A/2013B/13 (The GALAH pilot survey); A/2014A/25, A/2015A/19, A2017A/18 (The GALAH survey phase 1); A2018A/18 (Open clusters with HERMES); A2019A/1 (Hierarchical star formation in Ori OB1); A2019A/15, A/2020B/23, R/2022B/5, R/2023A/4, R2023B/5 (The GALAH survey phase 2); A/2015B/19, A/2016A/22, A/2016B/10, A/2017B/16, A/2018B/15 (The HERMES-TESS program); A/2015A/3, A/2015B/1, A/2015B/19, A/2016A/22, A/2016B/12, A/2017A/14, A/2020B/14 (The HERMES K2-follow-up program); R/2022B/02 and A/2023A/09 (Combining asteroseismology and spectroscopy in K2); A/2023A/8 (Resolving the chemical fingerprints of Milky Way mergers); and A/2023B/4 (s-process variations in southern globular clusters). We acknowledge the traditional owners of the land on which the AAT stands, the Gamilaraay people, and pay our respects to elders past and present. This paper includes data that has been provided by AAO Data Central (datacentral.org.au).
- **ASAS-SN:** ASAS-SN is supported by the Gordon and Betty Moore Foundation through grants GBMF5490 and GBMF10501, by the Alfred P. Sloan Foundation through grants G-2021-14192 and G-2026-79678, and by the U.S. National Science Foundation through grant AST-2407205. See also the rights note above and the [page of the team](https://asassn-v3.ifa.hawaii.edu/docs/citation.html).
