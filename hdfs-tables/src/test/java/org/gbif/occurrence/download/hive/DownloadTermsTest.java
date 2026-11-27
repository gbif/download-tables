/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.gbif.occurrence.download.hive;

import org.gbif.dwc.terms.DcTerm;
import org.gbif.dwc.terms.DwcTerm;
import org.gbif.dwc.terms.GbifInternalTerm;
import org.gbif.dwc.terms.GbifTerm;
import org.gbif.dwc.terms.ObisTerm;
import org.gbif.dwc.terms.Term;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.apache.commons.lang3.tuple.Pair;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class DownloadTermsTest {

  @Test
  public void newEventTermsTest() {
    Assertions.assertTrue(
        DownloadTerms.DOWNLOAD_VERBATIM_TERMS.contains(DwcTerm.fundingAttribution));
    Assertions.assertTrue(
        EventDownloadTerms.DOWNLOAD_VERBATIM_TERMS.contains(DwcTerm.fundingAttribution));
    Assertions.assertFalse(DownloadTerms.DOWNLOAD_VERBATIM_TERMS.contains(GbifTerm.dnaSequenceID));
    Assertions.assertFalse(DownloadTerms.DOWNLOAD_VERBATIM_TERMS.contains(DwcTerm.measurementType));
    Assertions.assertFalse(
        DownloadTerms.DOWNLOAD_VERBATIM_TERMS.contains(ObisTerm.measurementTypeID));
    Assertions.assertFalse(
        EventDownloadTerms.DOWNLOAD_VERBATIM_TERMS.contains(DwcTerm.measurementType));
    Assertions.assertFalse(
        EventDownloadTerms.DOWNLOAD_VERBATIM_TERMS.contains(ObisTerm.measurementTypeID));
  }

  @Test
  public void dnaTaxonTermsNotInDownloadsTest() {
    List<Term> dnaTaxonTerms =
        List.of(
            GbifInternalTerm.dnaClassifications,
            GbifInternalTerm.dnaTaxonomicStatuses,
            GbifInternalTerm.dnaTaxonomicIssues,
            GbifInternalTerm.dnaClassificationDetails,
            GbifInternalTerm.dnaChecklistKey);

    Map<String, Collection<Term>> downloadTerms =
        Map.of(
            "DOWNLOAD_INTERPRETED_TERMS", DownloadTerms.DOWNLOAD_INTERPRETED_TERMS,
            "DOWNLOAD_INTERPRETED_TERMS_WITH_GBIFID", DownloadTerms.DOWNLOAD_INTERPRETED_TERMS_WITH_GBIFID,
            "DOWNLOAD_VERBATIM_TERMS", DownloadTerms.DOWNLOAD_VERBATIM_TERMS,
            "DOWNLOAD_MULTIMEDIA_TERMS", DownloadTerms.DOWNLOAD_MULTIMEDIA_TERMS,
            "SIMPLE_WITH_VERBATIM_DOWNLOAD_TERMS", toTerms(DownloadTerms.SIMPLE_WITH_VERBATIM_DOWNLOAD_TERMS),
            "SPECIES_LIST_DOWNLOAD_TERMS", toTerms(DownloadTerms.SPECIES_LIST_DOWNLOAD_TERMS),
            "INTERNAL_DOWNLOAD_TERMS", DownloadTerms.INTERNAL_DOWNLOAD_TERMS,
            "INTERNAL_SEARCH_TERMS", DownloadTerms.INTERNAL_SEARCH_TERMS);

    downloadTerms.forEach(
        (name, terms) ->
            dnaTaxonTerms.forEach(
                dnaTerm ->
                    Assertions.assertFalse(
                        terms.contains(dnaTerm), dnaTerm.simpleName() + " found in " + name)));
  }

  @Test
  public void interpretedTermsKeepTheirCurrentOrder() {
    assertInOrder(
        List.copyOf(DownloadTerms.DOWNLOAD_INTERPRETED_TERMS_WITH_GBIFID),
        DcTerm.accessRights,
        DcTerm.bibliographicCitation,
        DcTerm.language,
        DcTerm.modified,
        DcTerm.publisher,
        DcTerm.references,
        DcTerm.rightsHolder,
        DcTerm.type,
        GbifTerm.datasetKey,
        GbifTerm.publishingCountry,
        GbifTerm.lastInterpreted,
        GbifTerm.depth,
        GbifTerm.issue,
        DwcTerm.projectID);

    assertInOrder(
        List.copyOf(DownloadTerms.DOWNLOAD_INTERPRETED_TERMS),
        DcTerm.accessRights,
        DcTerm.bibliographicCitation,
        DcTerm.language,
        DcTerm.modified,
        DcTerm.publisher,
        DcTerm.references,
        DcTerm.rightsHolder,
        DcTerm.type,
        GbifTerm.datasetKey,
        GbifTerm.publishingCountry,
        GbifTerm.lastInterpreted,
        GbifTerm.depth,
        GbifTerm.issue,
        DwcTerm.projectID);
  }

  private static Collection<Term> toTerms(Collection<Pair<DownloadTerms.Group, Term>> termPairs) {
    return termPairs.stream().map(Pair::getRight).collect(Collectors.toList());
  }

  private static void assertInOrder(List<Term> actual, Term... expectedOrder) {
    int previousIndex = -1;
    for (Term term : expectedOrder) {
      int index = actual.indexOf(term);
      System.out.println("Checking term: " + term + ", index: " + index + ", previous index: " + previousIndex);
      Assertions.assertTrue(index >= 0, "Missing term: " + term);
      Assertions.assertTrue(index > previousIndex, "Wrong order for term: " + term + " at index " + index + ", previous index: " + previousIndex);
      previousIndex = index;
    }
  }
}
