#pragma once

#include <base/shared_ptr_helper.h>
#include <Storages/System/IStorageSystemOneBlock.h>

namespace DB
{

class StorageSystemTokenizers final : public shared_ptr_helper<StorageSystemTokenizers>,
                                      public IStorageSystemOneBlock<StorageSystemTokenizers>
{
    friend struct shared_ptr_helper<StorageSystemTokenizers>;
public:
    std::string getName() const override { return "SystemTokenizers"; }

    static NamesAndTypesList getNamesAndTypes();

protected:
    using IStorageSystemOneBlock::IStorageSystemOneBlock;

    void fillData(MutableColumns & res_columns, ContextPtr context, const SelectQueryInfo & query_info) const override;
};

}
