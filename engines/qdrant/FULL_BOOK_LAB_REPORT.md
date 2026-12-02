# Full book lab verification (Qdrant, nbclient)

Each notebook ran in its own Jupyter kernel with the engine set to Qdrant (`engines/qdrant/run_labs_nbclient.py`). Executed copies are in `lab-runs/`.

- Notebooks: **42**
- ok: **30**
- error: **10**
- timeout: **0**
- kernel-died: **1**
- invalid-engine-switched: **1**

## invalid-engine-switched
- `chapters/ch14/4.question-answering-demo-application.ipynb` ran 13/13 cells, 103.8s
  - first error, cell 6: `HFValidationError: Repo id must be in the form 'repo_name' or 'namespace/repo_name': 'data/question-answering/roberta-base-squad2-fine-tuned'. Use `repo_type` argument if needed.`
  - +3 more

## error
- `chapters/ch05/1.open-information-extraction.ipynb` ran 11/11 cells, 1.6s
  - first error, cell 0: `ModuleNotFoundError: No module named 'spacy_experimental'`
  - +5 more
- `chapters/ch05/3.semantic-knowledge-graph.ipynb` ran 17/17 cells, 57.5s
  - first error, cell 0: `ConnectionError: HTTPConnectionPool(host='localhost', port=8983): Max retries exceeded with url: /solr/admin/collections?action=LIST&wt=json (Caused by NewConnectionError('<urll`
  - +1 more
- `chapters/ch06/1.skg-classification-disambiguation.ipynb` ran 7/7 cells, 47.1s
  - first error, cell 0: `ConnectionError: HTTPConnectionPool(host='localhost', port=8983): Max retries exceeded with url: /solr/admin/collections?action=LIST&wt=json (Caused by NewConnectionError('<urll`
  - +2 more
- `chapters/ch06/bonus.phrase-detection.ipynb` ran 13/13 cells, 12.7s
  - first error, cell 4: `AnalysisException: Column 'searches.type' does not exist. Did you mean one of the following? []; line 3 pos 33;
'Aggregate ['keyword, 'user], ['lower('trim('searches.target)) AS k`
  - +1 more
- `chapters/ch06/bonus.related-terms-from-documents.ipynb` ran 15/15 cells, 15.4s
  - first error, cell 0: `NameError: name 'get_spark_sessions' is not defined`
  - +10 more
- `chapters/ch09/1.personalization.ipynb` ran 16/16 cells, 1196.9s
  - first error, cell 10: `ResponseHandlingException: timed out`
  - +2 more
- `chapters/ch11/a.synthesize-search-sessions.ipynb` ran 5/5 cells, 2.3s
  - first error, cell 0: `ModuleNotFoundError: No module named 'ch11'`
  - +4 more
- `chapters/ch13/4.semantic-search.ipynb` ran 17/17 cells, 389.8s
  - first error, cell 13: `ResponseHandlingException: [Errno 111] Connection refused`
  - +2 more
- `chapters/ch13/5.quantization.ipynb` ran 14/14 cells, 1542.0s
  - first error, cell 12: `ConnectionRefusedError: [Errno 111] Connection refused`
  - +1 more
- `chapters/ch13/ch13-tokenizer-analysis.ipynb` ran 8/8 cells, 37.0s
  - first error, cell 6: `AttributeError: 'list' object has no attribute 'tokens'`
  - +1 more

## kernel-died
- `chapters/ch14/3.question-answering-fine-tuning.ipynb` ran 14/15 cells, 121.8s

## ok
- `chapters/ch03/1.vectors-and-text-similarity.ipynb` ran 22/22 cells, 1.7s
- `chapters/ch03/2.controlling-relevance.ipynb` ran 4/4 cells, 1.7s
- `chapters/ch04/1.setting-up-the-retrotech-dataset.ipynb` ran 9/9 cells, 151.7s
- `chapters/ch04/2.signals-boosting.ipynb` ran 6/6 cells, 67.2s
- `chapters/ch05/2.index-datasets.ipynb` ran 4/4 cells, 185.4s
- `chapters/ch06/2.related-keywords-from-signals.ipynb` ran 18/18 cells, 90.3s
- `chapters/ch06/3.spell-correction.ipynb` ran 13/13 cells, 109.5s
- `chapters/ch07/1.index-datasets.ipynb` ran 6/6 cells, 54.8s
- `chapters/ch07/2.semantic-search.ipynb` ran 29/29 cells, 92.7s
- `chapters/ch08/1.signals-boosting.ipynb` ran 25/25 cells, 477.3s
- `chapters/ch09/2.embedding-based-personalization.ipynb` ran 28/28 cells, 2313.9s
- `chapters/ch10/1.setup-the-movie-db.ipynb` ran 3/3 cells, 124.1s
- `chapters/ch10/2.judgments-and-logging.ipynb` ran 10/10 cells, 21.5s
- `chapters/ch10/3.pairwise-transform.ipynb` ran 10/10 cells, 15.7s
- `chapters/ch10/4.train-and-evaluate-the-model.ipynb` ran 14/14 cells, 7.0s
- `chapters/ch11/1.click-through-rate-judgments.ipynb` ran 17/17 cells, 16.5s
- `chapters/ch11/2.sdbn-judgments-to-overcome-position-bias.ipynb` ran 11/11 cells, 9.7s
- `chapters/ch11/3.SDBN-Confidence-Bias.ipynb` ran 16/16 cells, 13.4s
- `chapters/ch11/4.train-upload-search-ltr.ipynb` ran 19/19 cells, 68.1s
- `chapters/ch12/0.setup.ipynb` ran 6/6 cells, 4.7s
- `chapters/ch12/1.ab-testing-to-active-learning.ipynb` ran 37/37 cells, 3339.2s
- `chapters/ch13/1.setting-up-the-outdoors-dataset.ipynb` ran 8/8 cells, 164.0s
- `chapters/ch13/2.introduction-to-transformers.ipynb` ran 5/5 cells, 35.0s
- `chapters/ch13/3.natural-language-autocomplete.ipynb` ran 30/30 cells, 349.3s
- `chapters/ch14/1.question-answering-visualizer.ipynb` ran 10/10 cells, 48.8s
- `chapters/ch14/2.question-answering-data-preparation.ipynb` ran 11/11 cells, 911.1s
- `chapters/ch15/1.llm-exploration.ipynb` ran 17/17 cells, 14.4s
- `chapters/ch15/2.multimodal-and-hybrid-search.ipynb` ran 20/20 cells, 1893.2s
- `chapters/ch15/a.generate-movie-embeddings.ipynb` ran 5/5 cells, 15.4s
- `chapters/welcome.ipynb` ran 1/2 cells, 2.2s
