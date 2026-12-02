#!/bin/zsh

# A little script to generate CSV with comparable values next to
# each other (precision, recall, nDCG).
#
# You can upload the content of the generated CSVs on websites like
# <https://plotiq.app/box-plot-maker> to generate pretty boxplots.

if [ $# -lt 2 ]
then
    echo "Usage: $0 <meili-report> <es-report> <output-report> <leftName?> <rightName?>"
    echo
    echo "Example usage: ./gen-combined-csv.sh ft-frequency-typos elasticsearch-ft-typos clean-ft-typos"
    return
fi

local leftName="${4:-Meili}"
local rightName="${5:-ES}"

echo "$leftName@20,$rightName@20,$leftName@50,$rightName@50" > dbg-precision.csv
xsv cat columns $1.csv $2.csv | xsv select 'precision@20[0],precision@20[1],precision@50[0],precision@50[1]' | xsv slice -s 1 -n >> dbg-precision.csv
echo "$leftName@20,$rightName@20,$leftName@50,$rightName@50" > precision-$3.csv
xsv cat columns $1.csv $2.csv | xsv select 'precision@20[0],precision@20[1],precision@50[0],precision@50[1]' | xsv slice -s 1 -n >> precision-$3.csv

echo "$leftName@20,$rightName@20,$leftName@50,$rightName@50" > dbg-recall.csv
xsv cat columns $1.csv $2.csv | xsv select 'recall@20[0],recall@20[1],recall@50[0],recall@50[1]' | xsv slice -s 1 -n >> dbg-recall.csv
echo "$leftName@20,$rightName@20,$leftName@50,$rightName@50" > recall-$3.csv
xsv cat columns $1.csv $2.csv | xsv select 'recall@20[0],recall@20[1],recall@50[0],recall@50[1]' | xsv slice -s 1 -n >> recall-$3.csv

echo "$leftName@20,$rightName@20,$leftName@50,$rightName@50" > dbg-ndcg.csv
xsv cat columns $1.csv $2.csv | xsv select 'nDCG@20[0],nDCG@20[1],nDCG@50[0],nDCG@50[1]' | xsv slice -s 1 -n >> dbg-ndcg.csv
echo "$leftName@20,$rightName@20,$leftName@50,$rightName@50" > ndcg-$3.csv
xsv cat columns $1.csv $2.csv | xsv select 'nDCG@20[0],nDCG@20[1],nDCG@50[0],nDCG@50[1]' | xsv slice -s 1 -n >> ndcg-$3.csv
