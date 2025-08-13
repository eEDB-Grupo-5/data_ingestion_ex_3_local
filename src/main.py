import argparse
from src.pipelines import process_bancos_spark, process_empregados_spark, process_reclamacoes_spark, join_and_load_spark

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--step", required=True, choices=["bancos", "empregados", "reclamacoes", "join_and_load"])
    args = parser.parse_args()

    if args.step == "bancos":
        process_bancos_spark.run()
    elif args.step == "empregados":
        process_empregados_spark.run()
    elif args.step == "reclamacoes":
        process_reclamacoes_spark.run()
    elif args.step == "join_and_load":
        join_and_load_spark.run()

if __name__ == "__main__":
    main()