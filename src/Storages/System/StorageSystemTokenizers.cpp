#include <Storages/System/StorageSystemTokenizers.h>
#include <DataTypes/DataTypeString.h>
#include <Interpreters/Context.h>
#include <Interpreters/TokenizerFactory.h>


namespace DB
{

NamesAndTypesList StorageSystemTokenizers::getNamesAndTypes()
{
    return {
        {"name", std::make_shared<DataTypeString>()},
    };
}

void StorageSystemTokenizers::fillData(MutableColumns & res_columns, ContextPtr, const SelectQueryInfo &) const
{
    const auto & tokenizers = TokenizerFactory::instance().getAllTokenizers();
    for (const auto & [name, _] : tokenizers)
        res_columns[0]->insert(name);
}

}
